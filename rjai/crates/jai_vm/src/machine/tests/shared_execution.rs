use super::*;

#[test]
fn shared_execution_world_and_public_memory_receipts_have_transferable_ownership() {
    fn assert_send<T: Send>() {}
    fn assert_send_sync<T: Send + Sync>() {}

    assert_send::<super::super::MachineWorld>();
    assert_send_sync::<super::super::memory::Memory>();
    assert_send_sync::<super::super::memory::MemoryDomain>();
    // Machine's Rc local owner keeps advancing cores on their entering pthread.
    assert_send_sync::<super::super::MachineWorld>();
    assert_send_sync::<super::super::memory::MemoryAccess>();
    assert_send_sync::<super::super::Allocation>();
    assert_send_sync::<super::super::Activation>();
    assert_send_sync::<super::super::Run>();
    assert_send_sync::<super::super::RawReturn>();
}

pub(super) fn increment_memory_body(fixture: &mut Fixture) -> Function {
    let s64 = fixture.primitive(PrimitiveType::S64);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: s64,
        typed: true,
    });
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(vec![pointer], vec![s64]));
    let entry = builder.create_block();
    let argument = builder
        .add_block_parameter(entry, pointer, jai_jir::ValueClass::Runtime)
        .unwrap();
    let place = builder
        .append_project_dereference(entry, argument, s64, 8, None)
        .unwrap();
    let value = builder.append_load(entry, place, None).unwrap();
    let increment = builder
        .append_constant(entry, s64, fixture.integer(7), None)
        .unwrap();
    let value = builder
        .append_binary(
            entry,
            s64,
            value,
            increment,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    builder.append_store(entry, place, value, None).unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    builder.finish().unwrap()
}

#[test]
fn shared_execution_world_keeps_populated_memory_and_code_across_pthreads_and_unwind() {
    let mut fixture = Fixture::new();
    let body = increment_memory_body(&mut fixture);
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), body);
    let inputs = bodies.execution_inputs(&fixture.image());
    let product = inputs.executable_product(&key(1));
    drop(inputs);

    let mut machine = Machine::new().unwrap();
    let allocation = machine.memory.allocate(8, 8).unwrap();
    let address = allocation.address();
    machine.memory.write(address, &55i64.to_le_bytes()).unwrap();
    let argument =
        super::super::ExecutionArgument::encoded(allocation.into_representation(), &machine);
    let world = Arc::clone(&machine.world);
    let execution_policy = Arc::clone(machine.execution_policy());
    let native_budget = crate::VmExecutionBudget::with_instruction_limit(0);
    let service_budget = crate::VmExecutionBudget::unlimited();
    let entering_budget = service_budget.clone();
    let creator = std::thread::current().id();
    let returned = machine
        .call_native_function(
            Some(&native_budget),
            jai_engine::RuntimeCheckMode::NONFATAL,
            &[],
            move || {
                [false, true, false].map(|interrupt| {
                    let world = Arc::clone(&world);
                    let product = Arc::clone(&product);
                    let argument = argument.clone();
                    let budget = entering_budget.clone();
                    let execution_policy = Arc::clone(&execution_policy);
                    std::thread::spawn(move || {
                        assert_ne!(std::thread::current().id(), creator);
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            let mut executor = Machine::from_world(
                                Arc::clone(&world),
                                Rc::new(super::super::local::Execution::new(world.memory.clone())),
                                execution_policy,
                                None,
                                None,
                            );
                            let activation = executor
                                .prepare_callback_activation(
                                    product,
                                    Some(budget),
                                    jai_engine::RuntimeCheckMode::NONFATAL,
                                    jai_ffi::NativeEnvironment::ordinary().snapshot(),
                                )
                                .unwrap();
                            assert!(matches!(
                                executor
                                    .start(&activation, activation.prepared_input(&executor), &[
                                        argument
                                    ])
                                    .unwrap(),
                                super::super::ActivationStop::Returned
                            ));
                            let result = activation.observe(&executor).unwrap().returned.unwrap();
                            let value =
                                i64::from_le_bytes(result.bytes(0).unwrap().try_into().unwrap());
                            drop(result);
                            if interrupt {
                                panic!("after shared write");
                            }
                            value
                        }))
                        .map_err(|payload| {
                            *payload
                                .downcast::<&'static str>()
                                .expect("original worker panic")
                        })
                    })
                    .join()
                    .unwrap()
                })
            },
        )
        .unwrap();
    assert_eq!(returned.value, [Ok(62), Err("after shared write"), Ok(76)]);
    assert!(returned.trap.is_none());
    assert!(returned.output.is_empty());
    assert_eq!(
        machine.memory.bytes(address, 8).unwrap(),
        76i64.to_le_bytes()
    );
    assert_eq!(native_budget.metrics().instructions, 0);
    assert!(service_budget.metrics().instructions > 0);
    assert!(machine.local.parked_runs.borrow().is_empty());
}
