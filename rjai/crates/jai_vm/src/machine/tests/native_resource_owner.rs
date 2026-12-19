#[cfg(target_os = "linux")]
use std::os::fd::AsRawFd;
use std::sync::Mutex;

use super::super::native_resources::tests::{GATE_TEST, assert_gate_free};
use super::*;
use crate::machine::{ActivationStop, NativeResource};

fn terminal_execution(
    identity: Option<super::super::ActivationIdentity>,
    terminator: Terminator,
    prepare: impl FnOnce(Option<&super::super::ExecutionServiceOwner>),
) -> (ActivationStop, Option<Arc<super::super::RawReturn>>) {
    let fixture = Fixture::new();
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), Vec::new()));
    builder.set_runtime(true);
    let entry = builder.create_block();
    builder.set_terminator(entry, terminator, None).unwrap();
    let mut bodies = Bodies {
        activation_identity: identity,
        ..Bodies::default()
    };
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let product = inputs.executable_product(&key(1));
    let owner = product.service_owner();
    prepare(owner);
    let mut machine = Machine::new().unwrap();
    let activation = machine
        .prepare_start(start_input(Rc::clone(&inputs), key(1)))
        .unwrap();
    let input = activation.prepared_input(&machine);
    let stop = machine.start(&activation, input, &[]).unwrap();
    let returned = activation.observe(&machine).unwrap().returned;
    // Keep semantic input storage alive until the activation has retained its
    // terminal return projection.
    drop(fixture);
    (stop, returned)
}

#[test]
fn callback_mutates_a_retained_code_view_until_callback_quiescence() {
    super::super::placement_tests::with_compiler_records(|source_image, records| {
        let mut store = jai_codetree::CodeTreeStore::new();
        let pin = store
            .publish(crate::code_fixtures::expression(
                jai_base::UnitId(903),
                jai_base::FileId(903),
                b"7",
            ))
            .unwrap();
        let code = crate::CodeValue::Code(crate::OwnedCode {
            owner: store.owner().into(),
            handle: store.code_handle(pin.version()).unwrap(),
        });
        let graph = jai_codetree::CodeGraphImage::close(pin.clone(), |_, _| None).unwrap();
        let reference = super::super::OwnedCodeReference::from_pin(
            crate::PinnedCodeValue::from_graph(code, graph).unwrap(),
            None,
        );
        drop(store);
        let mut types = source_image.types.clone();
        let mut constants = source_image.constants.clone();
        let s64 = types.intern(Type::Primitive(PrimitiveType::S64));
        let node = records.record_type("Code_Node").unwrap();
        let literal = records.record_type("Code_Literal").unwrap();
        let node_pointer = types.intern(Type::Pointer {
            pointee: node,
            typed: true,
        });
        let literal_pointer = types.intern(Type::Pointer {
            pointee: literal,
            typed: true,
        });
        let replacement = constants.intern(ConstantValue::Integer(41.into()));
        let image = Image {
            owner: source_image.owner,
            types: &types,
            aggregates: source_image.aggregates,
            constants: &constants,
            target: source_image.target,
            type_infos: source_image.type_infos,
            semantic: source_image.semantic,
        };
        let execution = Rc::new(crate::CompilationExecution::default());
        let mut machine = Machine::with_compilation_execution(
            jai_module_libraries::ProviderInputs::external_only(),
            Rc::clone(&execution),
        )
        .unwrap();
        let view = machine
            .code_node_view(source_image, records, reference.clone())
            .unwrap();
        let root = view.nodes[pin.root.0 as usize].clone();
        let offset =
            super::super::placement_tests::literal_word_offset(&mut machine, &image, literal);

        let mut callback_signature = signature(vec![node_pointer], vec![s64]);
        callback_signature.calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
        let mut builder = FunctionBuilder::new(SignatureId(1), callback_signature);
        let entry = builder.create_block();
        let node_value = builder
            .add_block_parameter(entry, node_pointer, jai_jir::ValueClass::Runtime)
            .unwrap();
        let literal_value = builder
            .append_cast(entry, literal_pointer, node_value, CastKind::Pointer, None)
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
        let replacement = builder
            .append_constant(entry, s64, replacement, None)
            .unwrap();
        builder
            .append_store(entry, field, replacement, None)
            .unwrap();
        let result = builder.append_load(entry, field, None).unwrap();
        builder
            .set_terminator(
                entry,
                Terminator::Return {
                    values: vec![result],
                },
                None,
            )
            .unwrap();
        let mut bodies = Bodies {
            activation_identity: Some(super::super::ActivationIdentity::fresh()),
            ..Bodies::default()
        };
        bodies.functions.insert(key(1), builder.finish().unwrap());
        let inputs = bodies.execution_inputs(&image);
        machine.creator_services().unwrap().install(&inputs);
        let product = inputs.executable_product(&key(1));
        let function = machine.register_executable(Arc::clone(&product));
        let prepared = machine
            .prepare_native_callback(product, "code_view".into(), None)
            .unwrap();
        prepared.bind_function(function);
        let callback_address = prepared.value().address();
        prepared.publish();
        drop(prepared);
        // SAFETY: the published trampoline has the C pointer-to-s64 signature
        // declared above, and the execution owns it through callback quiescence.
        let callback: unsafe extern "C" fn(*mut std::ffi::c_void) -> i64 =
            unsafe { std::mem::transmute(callback_address) };
        let result = machine
            .call_native_function(None, execution.policy().arithmetic(), &[], || {
                // SAFETY: root is the live canonical Code_Node allocation and
                // the callback runs synchronously while its view is retained.
                unsafe { callback(root.address() as *mut std::ffi::c_void) }
            })
            .unwrap();
        assert_eq!(result.value, 41);
        assert!(result.trap.is_none());
        assert!(execution.policy().take_callback_failures().is_empty());
        execution.finish_callbacks();
        let repeated = machine
            .code_node_view(source_image, records, reference.clone())
            .unwrap();
        assert_eq!(
            repeated.nodes[pin.root.0 as usize].address(),
            root.address(),
            "the quiescent callback leaves the same ordinary view published"
        );
        let field = root.offset_bytes(i128::from(offset)).unwrap();
        let observed = machine.memory.domain().read_reference(&field, 8).unwrap();
        assert_eq!(
            observed.initialized_bytes(0..8).unwrap(),
            &41_i64.to_le_bytes()
        );
        assert_eq!(
            crate::CodeTreeRuntime::from_graph(reference.captured().graph())
                .literal_s64(code)
                .unwrap(),
            7,
            "the original Code snapshot remains immutable"
        );
    });
}

#[test]
fn callback_custody_rejects_another_scope_even_with_the_same_activation_identity() {
    let identity = super::super::ActivationIdentity::fresh();
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let mut callback_signature = signature(Vec::new(), vec![s64]);
    callback_signature.calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
    let mut builder = FunctionBuilder::new(SignatureId(1), callback_signature);
    let block = builder.create_block();
    let result = builder
        .append_constant(block, s64, fixture.integer(83), None)
        .unwrap();
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let mut bodies = Bodies {
        activation_identity: Some(identity),
        ..Bodies::default()
    };
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let first = bodies
        .execution_inputs(&fixture.image())
        .executable_product(&key(1));
    let second = Arc::new(super::super::ExecutableInputProduct::new(
        first.shared_image(),
        None,
        *first.target(),
        first.source_owner(),
        key(1),
        Some(Arc::new(super::super::ExecutionServiceOwner::new(identity))),
    ));
    assert!(
        super::super::ExecutionInputKey::of(first.as_ref())
            == super::super::ExecutionInputKey::of(second.as_ref()),
        "the ordinary procedure registry key cannot distinguish these owners"
    );
    let lease = first
        .service_owner()
        .unwrap()
        .native_resource_lease()
        .unwrap();
    let execution = Rc::new(crate::CompilationExecution::default());
    let mut machine = Machine::with_compilation_execution(
        jai_module_libraries::ProviderInputs::external_only(),
        Rc::clone(&execution),
    )
    .unwrap();
    let fault = match super::super::exec::prepare_product_with_native_resource_lease(
        &mut machine,
        Arc::clone(&second),
        jai_engine::RuntimeCheckMode::NONFATAL,
        super::super::ActivationIdentity::fresh(),
        Some(Arc::new(lease)),
    ) {
        Ok(_) => panic!("a different resource scope cannot authorize callback entry"),
        Err(fault) => fault,
    };
    assert!(
        fault
            .message
            .contains("custody belongs to another execution owner")
    );
    let function = machine.register_executable(first);
    let prepared = machine
        .prepare_native_callback(second, "mismatched_callback".into(), None)
        .unwrap();
    prepared.bind_function(function);
    let address = prepared.value().address();
    prepared.publish();
    drop(prepared);
    let result = std::thread::spawn(move || {
        // SAFETY: the prepared callback has the fixture's contextless
        // C () -> i64 signature and execution retains its trampoline.
        let callback: unsafe extern "C" fn() -> i64 = unsafe { std::mem::transmute(address) };
        // SAFETY: the retained callback has the signature above and remains
        // callable on this thread through its admission guard.
        unsafe { callback() }
    })
    .join()
    .unwrap();
    assert_eq!(result, 0);
    let failures = execution.policy().take_callback_failures();
    assert_eq!(failures.len(), 1);
    assert!(
        matches!(&failures[0].cause, crate::CallbackCause::Fault(fault)
        if fault.message.contains("custody belongs to another execution owner"))
    );
    execution.finish_callbacks();
}

#[test]
fn creator_callback_resource_operations_use_its_exact_owner_when_inputs_collide() {
    let _guard = GATE_TEST.lock().unwrap();
    let identity = super::super::ActivationIdentity::fresh();
    let mut fixture = Fixture::new();
    let s32 = fixture.primitive(PrimitiveType::S32);
    let s64 = fixture.primitive(PrimitiveType::S64);
    let u64_type = fixture.primitive(PrimitiveType::U64);
    let bool_type = fixture.primitive(PrimitiveType::Bool);
    let mut shape = signature(vec![s32], vec![s64]);
    shape.calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
    let mut builder = FunctionBuilder::new(SignatureId(1), shape);
    let entry = builder.create_block();
    builder
        .add_block_parameter(entry, s32, jai_jir::ValueClass::Runtime)
        .unwrap();
    let owner = builder
        .append_execution_resource(
            entry,
            &[u64_type, bool_type],
            jai_jir::ExecutionResourceOp::Owner,
            None,
        )
        .unwrap()[0];
    let resource = builder
        .append_execution_resource(
            entry,
            &[u64_type, bool_type],
            jai_jir::ExecutionResourceOp::AcquirePublisherGate,
            None,
        )
        .unwrap()[0];
    builder
        .append_execution_resource(
            entry,
            &[],
            jai_jir::ExecutionResourceOp::Release { owner, resource },
            None,
        )
        .unwrap();
    let answer = builder
        .append_constant(entry, s64, fixture.integer(73), None)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![answer],
            },
            None,
        )
        .unwrap();
    let mut bodies = Bodies {
        activation_identity: Some(identity),
        ..Bodies::default()
    };
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let registered_product = inputs.executable_product(&key(1));
    let other_owner = registered_product.service_owner().unwrap();
    let dropped = Arc::new(std::sync::Mutex::new(Vec::new()));
    let other_resource = other_owner
        .register_owned_native_resource(super::super::NativeResource::Probe(
            super::super::native_resources::DropProbe {
                id: 1,
                dropped: Arc::clone(&dropped),
            },
        ))
        .unwrap();
    let callback_product = Arc::new(super::super::ExecutableInputProduct::new(
        registered_product.shared_image(),
        None,
        *registered_product.target(),
        registered_product.source_owner(),
        key(1),
        Some(Arc::new(super::super::ExecutionServiceOwner::new(identity))),
    ));
    assert!(
        super::super::ExecutionInputKey::of(registered_product.as_ref())
            == super::super::ExecutionInputKey::of(callback_product.as_ref())
    );
    let execution = Rc::new(crate::CompilationExecution::default());
    let mut machine = Machine::with_compilation_execution(
        jai_module_libraries::ProviderInputs::external_only(),
        Rc::clone(&execution),
    )
    .unwrap();
    machine.creator_services().unwrap().install(&inputs);
    let function = machine.register_executable(Arc::clone(&callback_product));
    let prepared = machine
        .prepare_native_callback(callback_product, "resource_owner".into(), None)
        .unwrap();
    prepared.bind_function(function);
    let address = prepared.value().address();
    prepared.publish();
    drop(prepared);
    // SAFETY: the published fixture's callback has the declared C ABI.
    let callback: unsafe extern "C" fn(i32) -> i64 = unsafe { std::mem::transmute(address) };
    let result = machine
        .call_native_function(None, execution.policy().arithmetic(), &[], || {
            // SAFETY: the callback remains published through this call.
            unsafe { callback(0) }
        })
        .unwrap();
    assert_eq!(result.value, 73);
    assert!(result.trap.is_none());
    assert!(
        dropped.lock().unwrap().is_empty(),
        "the other scope remains intact"
    );
    assert_gate_free();
    assert!(execution.policy().take_callback_failures().is_empty());
    execution.finish_callbacks();
    assert!(dropped.lock().unwrap().is_empty());
    assert!(other_owner.release_owned_native_resource(other_resource));
    assert_eq!(*dropped.lock().unwrap(), [1]);
}

#[test]
fn retained_callback_nested_foreign_owner_obeys_that_owners_admission() {
    let _guard = GATE_TEST.lock().unwrap();
    for retired in [false, true] {
        let mut fixture = Fixture::new();
        let s32 = fixture.primitive(PrimitiveType::S32);
        let s64 = fixture.primitive(PrimitiveType::S64);
        let u64_type = fixture.primitive(PrimitiveType::U64);
        let bool_type = fixture.primitive(PrimitiveType::Bool);
        let inner_shape = signature(vec![s32], vec![s64]);
        let procedure = fixture.types.intern(Type::Procedure {
            parameters: vec![jai_semantic_model::ProcedureParameter {
                name: None,
                ty: s32,
                default_source: None,
                using: false,
                policy: jai_semantic_model::ProcedureParameterPolicy::Runtime,
            }],
            returns: vec![s64],
            return_names: vec![None],
            directives: Default::default(),
            must_returns: vec![false],
            generic_parameters: Vec::new(),
            calling_convention: jai_semantic_model::CallingConvention::Jai,
            context: false,
            variadic_parameter: None,
            specialization_key: Vec::new(),
        });
        let mut inner = FunctionBuilder::new(SignatureId(2), inner_shape.clone());
        let block = inner.create_block();
        inner
            .add_block_parameter(block, s32, jai_jir::ValueClass::Runtime)
            .unwrap();
        let owner = inner
            .append_execution_resource(
                block,
                &[u64_type, bool_type],
                jai_jir::ExecutionResourceOp::Owner,
                None,
            )
            .unwrap()[0];
        let resource = inner
            .append_execution_resource(
                block,
                &[u64_type, bool_type],
                jai_jir::ExecutionResourceOp::AcquirePublisherGate,
                None,
            )
            .unwrap()[0];
        inner
            .append_execution_resource(
                block,
                &[],
                jai_jir::ExecutionResourceOp::Release { owner, resource },
                None,
            )
            .unwrap();
        let answer = inner
            .append_constant(block, s64, fixture.integer(73), None)
            .unwrap();
        inner
            .set_terminator(
                block,
                Terminator::Return {
                    values: vec![answer],
                },
                None,
            )
            .unwrap();
        let mut terminal = FunctionBuilder::new(SignatureId(3), signature(Vec::new(), Vec::new()));
        let block = terminal.create_block();
        terminal
            .set_terminator(block, Terminator::Return { values: Vec::new() }, None)
            .unwrap();
        let mut inner_bodies = Bodies {
            activation_identity: Some(super::super::ActivationIdentity::fresh()),
            ..Bodies::default()
        };
        inner_bodies
            .functions
            .insert(key(2), inner.finish().unwrap());
        inner_bodies
            .functions
            .insert(key(3), terminal.finish().unwrap());

        let mut callback_shape = signature(vec![procedure, s32], vec![s64]);
        callback_shape.calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
        let mut callback = FunctionBuilder::new(SignatureId(1), callback_shape);
        callback.register_signature(SignatureId(2), inner_shape);
        let block = callback.create_block();
        let callee = callback
            .add_block_parameter(block, procedure, jai_jir::ValueClass::Runtime)
            .unwrap();
        let argument = callback
            .add_block_parameter(block, s32, jai_jir::ValueClass::Runtime)
            .unwrap();
        let values = callback
            .append_call(
                block,
                Callee::Indirect {
                    value: callee,
                    signature: SignatureId(2),
                },
                vec![argument],
                None,
                jai_base::Inlining::Automatic,
            )
            .unwrap();
        callback
            .set_terminator(block, Terminator::Return { values }, None)
            .unwrap();
        let mut callback_bodies = Bodies {
            activation_identity: Some(super::super::ActivationIdentity::fresh()),
            ..Bodies::default()
        };
        callback_bodies
            .functions
            .insert(key(1), callback.finish().unwrap());
        let inner_inputs = inner_bodies.execution_inputs(&fixture.image());
        let callback_inputs = callback_bodies.execution_inputs(&fixture.image());
        let execution = Rc::new(crate::CompilationExecution::default());
        let mut machine = Machine::with_compilation_execution(
            jai_module_libraries::ProviderInputs::external_only(),
            Rc::clone(&execution),
        )
        .unwrap();
        let inner_address = machine
            .procedure_address(&inner_inputs, &key(2), "inner")
            .unwrap();
        let callback_address = machine
            .procedure_address(&callback_inputs, &key(1), "nested_resource")
            .unwrap();
        if retired {
            assert!(matches!(
                machine
                    .run(
                        Rc::clone(&inner_inputs),
                        &key(3),
                        &[],
                        None,
                        execution.policy().arithmetic()
                    )
                    .unwrap(),
                super::super::Outcome::Returned(_)
            ));
        }
        let result = std::thread::spawn(move || {
            // SAFETY: the callback and code-cell arguments match the fixture's
            // ABI and both registrations remain live until join.
            let invoke: unsafe extern "C" fn(u64, i32) -> i64 =
                unsafe { std::mem::transmute(callback_address) };
            // SAFETY: the callback accepts this code cell and an i32.
            unsafe { invoke(inner_address, 0) }
        })
        .join()
        .unwrap();
        let failures = execution.policy().take_callback_failures();
        if retired {
            assert_eq!(result, 0);
            assert_eq!(failures.len(), 1);
            assert!(
                matches!(&failures[0].cause, crate::CallbackCause::Fault(fault)
                if fault.message.contains("native resource scope is retired"))
            );
        } else {
            assert_eq!(result, 73, "{failures:?}");
            assert!(failures.is_empty(), "{failures:?}");
        }
        assert_gate_free();
        execution.finish_callbacks();
    }
}

fn run_publisher(close_before_end: bool, terminator: Terminator) -> ActivationStop {
    let mut fixture = Fixture::new();
    let u64_type = fixture.primitive(PrimitiveType::U64);
    let bool_type = fixture.primitive(PrimitiveType::Bool);
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), Vec::new()));
    builder.set_runtime(true);
    let entry = builder.create_block();
    let registration = builder
        .append_execution_resource(
            entry,
            &[u64_type, bool_type],
            jai_jir::ExecutionResourceOp::AcquirePublisherGate,
            None,
        )
        .unwrap();
    let resource = registration[0];
    if close_before_end {
        let owner = builder
            .append_execution_resource(
                entry,
                &[u64_type, bool_type],
                jai_jir::ExecutionResourceOp::Owner,
                None,
            )
            .unwrap()[0];
        builder
            .append_execution_resource(
                entry,
                &[],
                jai_jir::ExecutionResourceOp::Release { owner, resource },
                None,
            )
            .unwrap();
    }
    builder
        .set_terminator(
            entry,
            terminator,
            Some(debug_test_position(jai_jir::SourceSpan {
                file: jai_base::FileId(0),
                range: jai_base::TextRange::new(7, 8),
            })),
        )
        .unwrap();
    let mut bodies = Bodies {
        activation_identity: Some(super::super::ActivationIdentity::fresh()),
        ..Bodies::default()
    };
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let activation = machine.prepare_start(start_input(inputs, key(1))).unwrap();
    let input = activation.prepared_input(&machine);
    machine.start(&activation, input, &[]).unwrap()
}

#[test]
fn terminal_return_and_fault_release_the_publisher_gate() {
    let _guard = GATE_TEST.lock().unwrap();
    for explicit in [false, true] {
        assert!(matches!(
            run_publisher(explicit, Terminator::Return { values: Vec::new() }),
            ActivationStop::Returned
        ));
        assert_gate_free();
    }
    assert!(matches!(
        run_publisher(false, Terminator::Trap {
            kind: jai_jir::CheckKind::Assert
        }),
        ActivationStop::Failed
    ));
    assert_gate_free();
}

#[test]
fn terminal_return_releases_multiple_publishers_in_reverse_open_order() {
    let identity = super::super::ActivationIdentity::fresh();
    let dropped = Arc::new(Mutex::new(Vec::new()));
    let dropped_by_owner = Arc::clone(&dropped);
    let (stop, _) = terminal_execution(
        Some(identity),
        Terminator::Return { values: Vec::new() },
        |owner| {
            let owner = owner.unwrap();
            for id in [1, 2] {
                owner
                    .register_owned_native_resource(NativeResource::Probe(
                        super::super::native_resources::DropProbe {
                            id,
                            dropped: Arc::clone(&dropped_by_owner),
                        },
                    ))
                    .unwrap();
            }
        },
    );
    assert!(matches!(stop, ActivationStop::Returned));
    assert_eq!(*dropped.lock().unwrap(), [2, 1]);
}

#[test]
fn an_execution_without_a_resource_owner_cannot_acquire_the_gate() {
    let _guard = GATE_TEST.lock().unwrap();
    let mut fixture = Fixture::new();
    let u64_type = fixture.primitive(PrimitiveType::U64);
    let bool_type = fixture.primitive(PrimitiveType::Bool);
    let mut builder = FunctionBuilder::new(
        SignatureId(1),
        signature(Vec::new(), vec![u64_type, bool_type]),
    );
    builder.set_runtime(true);
    let entry = builder.create_block();
    let resources = builder
        .append_execution_resource(
            entry,
            &[u64_type, bool_type],
            jai_jir::ExecutionResourceOp::AcquirePublisherGate,
            None,
        )
        .unwrap();
    builder
        .set_terminator(entry, Terminator::Return { values: resources }, None)
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut machine = Machine::new().unwrap();
    let activation = machine.prepare_start(start_input(inputs, key(1))).unwrap();
    let input = activation.prepared_input(&machine);
    assert!(matches!(
        machine.start(&activation, input, &[]).unwrap(),
        ActivationStop::Returned
    ));
    assert_eq!(
        u64::from_le_bytes(
            activation
                .observe(&machine)
                .unwrap()
                .returned
                .unwrap()
                .bytes(0)
                .unwrap()
                .try_into()
                .unwrap()
        ),
        0
    );
    assert_eq!(
        activation
            .observe(&machine)
            .unwrap()
            .returned
            .unwrap()
            .bytes(1)
            .unwrap(),
        [0]
    );
    assert_gate_free();
}

#[test]
fn channel_step_address_cannot_escape_through_no_reset_after_release() {
    use crate::machine::exec::SlotWindow;
    use crate::machine::native_resources::put_resource_results;

    let mut fixture = Fixture::new();
    let status = fixture.primitive(PrimitiveType::S32);
    let extent = fixture.primitive(PrimitiveType::S64);
    let byte = fixture.primitive(PrimitiveType::U8);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let results = [(0, status, 4), (8, pointer, 8), (16, extent, 8)];
    let mut machine = Machine::new().unwrap();
    let owner = super::super::ActivationIdentity::fresh();
    let mut bytes = [0_u8; 4176];
    // SAFETY: the registration has exclusive use of bytes until dropped below.
    let view = unsafe {
        machine
            .memory
            .register_channel(owner, bytes.as_mut_ptr(), bytes.len())
    }
    .unwrap();
    let address = view.address(&machine.memory).unwrap();
    let mut storage = jai_memory::Representation::uninitialized(24).unwrap();
    let mut slots = SlotWindow::new(&mut storage, 0..24).unwrap();
    put_resource_results(
        &mut machine,
        &fixture.image(),
        &mut slots,
        &results,
        &[2, address, 4176],
        None,
    )
    .unwrap();
    assert_eq!(slots.bytes(8, 8).unwrap(), address.to_le_bytes());
    assert!(slots.interpretation(0).unwrap().is_none());
    assert!(slots.interpretation(16).unwrap().is_none());
    let retained = slots.representation(8, 8).unwrap();
    // WAIT clears the previous view; null is ordinary target data.
    put_resource_results(
        &mut machine,
        &fixture.image(),
        &mut slots,
        &results,
        &[0, 0, 0],
        None,
    )
    .unwrap();
    assert!(slots.interpretation(8).unwrap().is_none());
    drop(view);

    let mut store = jai_engine::WorkspaceStore::new();
    let workspace = store.create("channel-view").unwrap();
    super::compiler_data::publish_value(&mut machine, &mut store, workspace, &retained);
    let capture = crate::CompilerDataCapture::from_workspace(&store, workspace).unwrap();
    let mut builder =
        crate::DataImageBuilder::new(&fixture.types, &fixture.aggregates, fixture.target);
    builder.bind_compiler_data(&capture);
    assert!(matches!(
        builder.build_native(),
        Err(crate::DataImageError::ProcessLocalAddress { .. })
    ));
}

// The fixture targets Linux even on macOS and Windows. A live resource
// during suspension distinguishes host admission from an inactive result.
fn channel_probe(fixture: &mut Fixture, name: String, extent: i64) -> Function {
    channel_wait(fixture, name, extent, false)
}

fn channel_wait(fixture: &mut Fixture, name: String, extent: i64, workspace: bool) -> Function {
    let string = fixture.primitive(PrimitiveType::String);
    let s32 = fixture.primitive(PrimitiveType::S32);
    let s64 = fixture.primitive(PrimitiveType::S64);
    let word = fixture.primitive(PrimitiveType::U64);
    let byte = fixture.primitive(PrimitiveType::U8);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let name = fixture
        .constants
        .intern(jai_semantic_model::ConstantValue::String(name.into_bytes()));
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), Vec::new()));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let step = builder.create_block();
    let name = builder.append_constant(entry, string, name, None).unwrap();
    let extent = builder
        .append_constant(entry, s64, fixture.integer(extent), None)
        .unwrap();
    let opened = builder
        .append_execution_resource(
            entry,
            &[word, word],
            jai_jir::ExecutionResourceOp::ChannelOpen { name, extent },
            None,
        )
        .unwrap();
    if workspace {
        let boolean = fixture.primitive(PrimitiveType::Bool);
        use jai_jir::ExecutionResourceOp as Op;
        let gate = builder
            .append_execution_resource(entry, &[word, boolean], Op::AcquirePublisherGate, None)
            .unwrap()[0];
        let owner = builder
            .append_execution_resource(entry, &[word, boolean], Op::Owner, None)
            .unwrap()[0];
        let writer = builder
            .append_execution_resource(
                entry,
                &[word, word],
                Op::ConnectPublisherWriter { name },
                None,
            )
            .unwrap();
        builder
            .append_execution_resource(
                entry,
                &[],
                Op::Release {
                    owner,
                    resource: gate,
                },
                None,
            )
            .unwrap();
        // A second pump must see the same private writer. Interrupt it with
        // the gate still held while a direct listener shares the execution.
        builder
            .append_execution_resource(entry, &[word, boolean], Op::AcquirePublisherGate, None)
            .unwrap();
        builder
            .append_execution_resource(
                entry,
                &[s32, pointer, s64],
                Op::ChannelStep {
                    owner: writer[0],
                    resource: writer[1],
                },
                None,
            )
            .unwrap();
        builder
            .append_compile_time_value(
                entry,
                s64,
                jai_jir::CompileTimeOp::CompilerCurrentWorkspace,
                None,
            )
            .unwrap();
    }
    let owner = builder
        .add_block_parameter(step, word, jai_jir::ValueClass::Runtime)
        .unwrap();
    let resource = builder
        .add_block_parameter(step, word, jai_jir::ValueClass::Runtime)
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Suspend {
                dependency: "connected".into(),
                resume: step,
                resume_arguments: opened,
            },
            None,
        )
        .unwrap();
    builder
        .append_execution_resource(
            step,
            &[s32, pointer, s64],
            jai_jir::ExecutionResourceOp::ChannelStep { owner, resource },
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            step,
            Terminator::Suspend {
                dependency: "stepped".into(),
                resume: step,
                resume_arguments: vec![owner, resource],
            },
            None,
        )
        .unwrap();
    builder.finish().unwrap()
}

#[test]
fn private_publication_crosses_a_workspace_wait_and_retains_early_callbacks() {
    use super::super::native_resources::tests::open_listener;
    use super::super::{CleanWorkspaceReply, Outcome, WorkspaceStepOutcome, exec};

    let _guard = GATE_TEST.lock().unwrap();
    let name = format!("jai-vm-publish-{}", std::process::id());
    let mut fixture = Fixture::new();
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(key(1), channel_wait(&mut fixture, name.clone(), 4176, true));
    let word = fixture.primitive(PrimitiveType::U64);
    let boolean = fixture.primitive(PrimitiveType::Bool);
    let mut shape = signature(vec![word, word], vec![word]);
    shape.calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
    let mut builder = FunctionBuilder::new(SignatureId(2), shape);
    let block = builder.create_block();
    let direct = builder
        .add_block_parameter(block, word, jai_jir::ValueClass::Runtime)
        .unwrap();
    let id = builder
        .add_block_parameter(block, word, jai_jir::ValueClass::Runtime)
        .unwrap();
    let s32 = fixture.primitive(PrimitiveType::S32);
    builder
        .append_execution_resource(
            block,
            &[s32],
            jai_jir::ExecutionResourceOp::ChannelAlive {
                owner: direct,
                resource: id,
            },
            None,
        )
        .unwrap();
    let owner = builder
        .append_execution_resource(
            block,
            &[word, boolean],
            jai_jir::ExecutionResourceOp::Owner,
            None,
        )
        .unwrap()[0];
    let gate = builder
        .append_execution_resource(
            block,
            &[word, boolean],
            jai_jir::ExecutionResourceOp::AcquirePublisherGate,
            None,
        )
        .unwrap()[0];
    builder
        .append_execution_resource(
            block,
            &[],
            jai_jir::ExecutionResourceOp::Release {
                owner,
                resource: gate,
            },
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![owner],
            },
            None,
        )
        .unwrap();
    bodies.functions.insert(key(2), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let execution = Rc::new(crate::CompilationExecution::default());
    let mut machine = Machine::with_compilation_execution(
        jai_module_libraries::ProviderInputs::external_only(),
        Rc::clone(&execution),
    )
    .unwrap();
    let mode = jai_engine::RuntimeCheckMode::NONFATAL;
    let start = |machine: &mut Machine| {
        let outcome = machine
            .run_entry(
                Rc::clone(&inputs),
                &key(1),
                (None, exec::EntryMode::Publish {
                    usage: jai_jir::CtfeResultUse::Run,
                    yield_workspace: true,
                }),
                &[],
                None,
                mode,
            )
            .unwrap();
        let WorkspaceStepOutcome::Workspace(request) = machine.workspace_step(outcome).unwrap()
        else {
            panic!("expected a workspace operation")
        };
        request.continuation
    };
    // Dropping a workspace continuation must retire the private scope,
    // even while its decoded body remains cached for the next execution.
    let cancelled = {
        let publication = machine.publish_resources(Some(Default::default()));
        start(publication.machine)
    };
    assert!(!open_listener(name.as_bytes()));
    drop(cancelled);
    machine.reconcile_roots();
    assert_gate_free();
    assert!(open_listener(name.as_bytes()));
    let (continuation, address, (producer, id)) = {
        let publication = machine.publish_resources(Some(Default::default()));
        let callback = publication
            .machine
            .procedure_address(&inputs, &key(2), "owner")
            .unwrap();
        let claim = Arc::clone(publication.machine.publication_lease().unwrap());
        (
            start(publication.machine),
            callback,
            claim.sole_direct_channel(),
        )
    };
    assert!(!open_listener(name.as_bytes()));
    let WorkspaceStepOutcome::Vm(Outcome::Suspended { run, .. }) = machine
        .resume_workspace(continuation, CleanWorkspaceReply::WorkspaceId(27), None)
        .unwrap()
    else {
        panic!("expected the channel probe to suspend")
    };
    let Outcome::Suspended { run, dependency } =
        machine.resume(inputs.as_ref(), run, None).unwrap()
    else {
        panic!("expected a channel step")
    };
    assert_eq!(dependency, "stepped");
    assert!(super::super::native_resources::tests::gate_held());
    drop(run);
    machine.reconcile_roots();
    assert_gate_free();
    assert!(
        !open_listener(name.as_bytes()),
        "the callback still owns its producer's listener"
    );
    let [first, second] = std::thread::spawn(move || {
        // SAFETY: the retained C trampoline takes two u64 and returns one u64.
        let callback: unsafe extern "C" fn(u64, u64) -> u64 =
            unsafe { std::mem::transmute(address) };
        // SAFETY: registration remains live until the thread joins.
        unsafe { [callback(producer, id), callback(producer, id)] }
    })
    .join()
    .unwrap();
    // Publisher generations belong to callback invocations, not the shared
    // direct-channel scope. A later call cannot recognize a stale writer.
    assert_ne!(first, 0);
    assert_ne!(second, 0);
    assert_ne!(first, producer);
    assert_ne!(second, producer);
    assert_ne!(first, second);
    assert_gate_free();
    assert!(execution.policy().take_callback_failures().is_empty());
    execution.finish_callbacks();
    assert!(open_listener(name.as_bytes()));
}

#[test]
fn dropped_run_receipt_and_executor_shutdown_retire_the_primary_scope() {
    use super::super::native_resources::tests::open_listener;
    let name = format!("jai-vm-drop-{}", std::process::id());
    for shutdown in [false, true] {
        let mut fixture = Fixture::new();
        let mut bodies = Bodies {
            activation_identity: Some(super::super::ActivationIdentity::fresh()),
            ..Bodies::default()
        };
        bodies
            .functions
            .insert(key(1), channel_probe(&mut fixture, name.clone(), 4176));
        let inputs = bodies.execution_inputs(&fixture.image());
        let product = inputs.executable_product(&key(1));
        let owner = product.service_owner().unwrap();
        let mut machine = Machine::new().unwrap();
        let super::super::Outcome::Suspended { run, .. } = machine
            .run(
                inputs,
                &key(1),
                &[],
                None,
                jai_engine::RuntimeCheckMode::NONFATAL,
            )
            .unwrap()
        else {
            panic!("expected a connected channel")
        };
        assert_eq!(owner.native_resource_count(), 1);
        assert!(!open_listener(name.as_bytes()));
        if shutdown {
            drop(machine);
            assert!(open_listener(name.as_bytes()));
            drop(run);
        } else {
            drop(run);
            machine.reconcile_roots();
            assert!(open_listener(name.as_bytes()));
        }
        assert!(owner.native_resource_lease().is_none());
        assert_eq!(owner.native_resource_count(), 0);
    }
}

#[test]
fn cancelling_a_waiting_channel_releases_the_host_endpoint_for_immediate_retry() {
    let name = format!("jai-vm-listen-{}", std::process::id());
    for _ in 0..2 {
        let mut fixture = Fixture::new();
        let mut bodies = Bodies {
            activation_identity: Some(super::super::ActivationIdentity::fresh()),
            ..Bodies::default()
        };
        bodies
            .functions
            .insert(key(1), channel_probe(&mut fixture, name.clone(), 4176));
        let inputs = bodies.execution_inputs(&fixture.image());
        let product = inputs.executable_product(&key(1));
        let owner = product.service_owner().unwrap();
        let mut machine = Machine::new().unwrap();
        let activation = machine.prepare_start(start_input(inputs, key(1))).unwrap();
        let input = activation.prepared_input(&machine);
        assert!(matches!(
            machine.start(&activation, input, &[]).unwrap(),
            ActivationStop::Dependency(_)
        ));
        assert_eq!(owner.native_resource_count(), 1);
        machine.retire(&activation).unwrap();
        assert_eq!(owner.native_resource_count(), 0);
    }
}

#[cfg(target_os = "linux")]
#[test]
fn cancelling_after_connect_rights_and_mapping_releases_every_stage() {
    use std::io::{IoSlice, Read};
    use std::os::fd::AsFd;
    use std::os::linux::net::SocketAddrExt;
    use std::os::unix::net::{SocketAddr, UnixListener};

    use super::super::{ResumeInput, ResumeRequest};

    let name = format!("jai-vm-writer-{}", std::process::id());
    // SAFETY: geteuid has no caller-side preconditions.
    let uid = unsafe { libc::geteuid() };
    let address = SocketAddr::from_abstract_name(format!("{name}.{uid}").as_bytes()).unwrap();
    let listener = UnixListener::bind_addr(&address).unwrap();
    listener.set_nonblocking(true).unwrap();
    let memory = rustix::fs::memfd_create(name.as_str(), rustix::fs::MemfdFlags::CLOEXEC).unwrap();
    rustix::fs::ftruncate(&memory, 4176).unwrap();
    let mut offer = [0; 24];
    offer[..4].copy_from_slice(b"JSMC");
    offer[4] = 1;
    offer[16..].copy_from_slice(&4176_i64.to_le_bytes());
    // No offer, truncated/excess rights, fragmented, complete. Reuse the
    // exact same endpoint each time, so failure cannot poison the next run.
    for (bytes, count) in [(0, 0), (1, 8), (1, 2), (1, 1), (24, 1)] {
        let mut fixture = Fixture::new();
        let mut bodies = Bodies {
            activation_identity: Some(super::super::ActivationIdentity::fresh()),
            ..Bodies::default()
        };
        bodies
            .functions
            .insert(key(1), channel_probe(&mut fixture, name.clone(), 0));
        let inputs = bodies.execution_inputs(&fixture.image());
        let product = inputs.executable_product(&key(1));
        let owner = product.service_owner().unwrap();
        let mut machine = Machine::new().unwrap();
        let activation = machine.prepare_start(start_input(inputs, key(1))).unwrap();
        let input = activation.prepared_input(&machine);
        assert!(matches!(
            machine.start(&activation, input, &[]).unwrap(),
            ActivationStop::Dependency(_)
        ));
        let (mut peer, _) = listener.accept().unwrap();
        peer.set_nonblocking(true).unwrap();
        if count != 0 {
            let rights = vec![memory.as_fd(); count];
            let mut space = [std::mem::MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(8))];
            let mut control = rustix::net::SendAncillaryBuffer::new(&mut space);
            assert!(control.push(rustix::net::SendAncillaryMessage::ScmRights(&rights)));
            assert_eq!(
                rustix::net::sendmsg(
                    &peer,
                    &[IoSlice::new(&offer[..bytes])],
                    &mut control,
                    rustix::net::SendFlags::empty()
                )
                .unwrap(),
                bytes
            );
            assert!(matches!(
                machine
                    .advance(&activation, ResumeRequest {
                        expected_program: None,
                        input: ResumeInput::Dependency,
                    })
                    .unwrap(),
                ActivationStop::Dependency(_)
            ));
            assert_eq!(
                matching_open_description_count(memory.as_raw_fd()),
                if count == 1 { 2 } else { 1 }
            );
            assert_eq!(named_mapping_count(&name), usize::from(bytes == 24));
        }
        assert_eq!(owner.native_resource_count(), 1);
        machine.retire(&activation).unwrap();
        assert_eq!(owner.native_resource_count(), 0);
        assert_eq!(peer.read(&mut [0]).unwrap(), 0);
        assert_eq!(matching_open_description_count(memory.as_raw_fd()), 1);
        assert_eq!(named_mapping_count(&name), 0);
    }
}

#[cfg(target_os = "linux")]
fn matching_open_description_count(target: i32) -> usize {
    // SAFETY: zero is a valid initial stat structure; fstat fills it.
    let mut expected: libc::stat = unsafe { std::mem::zeroed() };
    // SAFETY: expected is writable and target is passed by value.
    assert_eq!(unsafe { libc::fstat(target, &mut expected) }, 0);
    std::fs::read_dir("/proc/self/fd")
        .unwrap()
        .filter_map(Result::ok)
        .filter_map(|entry| entry.file_name().to_str()?.parse::<i32>().ok())
        .filter(|fd| {
            // SAFETY: zero is a valid initial stat structure; fstat fills it.
            let mut actual: libc::stat = unsafe { std::mem::zeroed() };
            // SAFETY: actual is writable; closed or invalid fd values simply
            // make fstat fail.
            let matches = (unsafe { libc::fstat(*fd, &mut actual) }) == 0
                && actual.st_dev == expected.st_dev
                && actual.st_ino == expected.st_ino;
            if matches {
                // SAFETY: this is a non-mutating query on a live descriptor.
                let flags = unsafe { libc::fcntl(*fd, libc::F_GETFD) };
                assert!(flags >= 0 && flags & libc::FD_CLOEXEC != 0);
            }
            matches
        })
        .count()
}

#[cfg(target_os = "linux")]
fn named_mapping_count(name: &str) -> usize {
    std::fs::read_to_string("/proc/self/maps")
        .unwrap()
        .lines()
        .filter(|line| line.contains(name))
        .count()
}
