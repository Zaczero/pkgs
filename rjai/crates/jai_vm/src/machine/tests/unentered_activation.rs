use super::*;

#[test]
fn unentered_activation_starts_and_resumes_on_its_new_pthread_owner() {
    let mut fixture = Fixture::new();
    let mut bodies = Bodies::default();
    bodies
        .functions
        .insert(key(1), suspending_body(&mut fixture, 73, "child"));
    let inputs = bodies.execution_inputs(&fixture.image());
    let source = Rc::downgrade(&inputs);
    let mut machine = Machine::new().unwrap();
    let activation = machine
        .prepare_start(start_input(Rc::clone(&inputs), key(1)))
        .unwrap();
    let identity = activation.identity(&machine).unwrap();
    let old_receipt = activation.clone();
    let unentered = machine.detach_unentered(activation).unwrap();
    assert_eq!(
        old_receipt.check_start(&machine),
        Err(super::super::StartRefusal::Retired)
    );
    drop(inputs);
    drop(machine);
    assert!(source.upgrade().is_none());
    let entering = std::thread::current().id();
    let returned = std::thread::spawn(move || {
        assert_ne!(std::thread::current().id(), entering);
        let (mut machine, activation, input) = unentered.into_local();
        assert_eq!(activation.identity(&machine), Ok(identity));
        assert!(matches!(
            machine.start(&activation, input, &[]).unwrap(),
            super::super::ActivationStop::Dependency(wait) if wait.name == "child"
        ));
        let refusal = machine.detach_unentered(activation.clone()).unwrap_err();
        assert_eq!(*refusal.reason, super::super::StartRefusal::AlreadyStarted);
        assert_eq!(refusal.input.identity(&machine), Ok(identity));
        assert_eq!(
            machine
                .advance(&activation, super::super::ResumeRequest {
                    expected_program: None,
                    input: super::super::ResumeInput::Dependency,
                },)
                .unwrap(),
            super::super::ActivationStop::Returned
        );
        activation.observe(&machine).unwrap().returned.unwrap()
    })
    .join()
    .unwrap();
    assert_eq!(
        i64::from_le_bytes(returned.bytes(0).unwrap().try_into().unwrap()),
        73
    );
}

#[test]
fn dropping_an_unentered_transfer_returns_its_reserved_stack() {
    let fixture = Fixture::new();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), host_effect_body());
    let inputs = bodies.execution_inputs(&fixture.image());
    // This budget fits one reserved run stack, but not two.
    let mut machine = machine_with_heap_bytes(80 << 20);
    for _ in 0..3 {
        let activation = machine
            .prepare_start(start_input(Rc::clone(&inputs), key(1)))
            .unwrap();
        drop(machine.detach_unentered(activation).unwrap());
    }
}

#[test]
fn unentered_transfer_preserves_the_original_context_and_execution_budget() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let mut context_signature = signature(Vec::new(), Vec::new());
    context_signature.context_type = Some(s64);
    let mut builder = FunctionBuilder::new(SignatureId(1), context_signature);
    let entry = builder.create_block();
    builder
        .set_terminator(entry, Terminator::Return { values: vec![] }, None)
        .unwrap();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), builder.finish().unwrap());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut original = Machine::new().unwrap();
    let context = original.memory.allocate(8, 8).unwrap().retain(&original);
    let address = context.address();
    let budget = crate::VmExecutionBudget::with_instruction_limit(100);
    let budget_identity = budget.identity();
    let mut input = start_input(inputs, key(1));
    input.context = Some(context);
    input.budget = Some(budget);
    let activation = original.prepare_start(input).unwrap();
    let unentered = original.detach_unentered(activation).unwrap();
    std::thread::spawn(move || {
        let (mut machine, activation, input) = unentered.into_local();
        assert_eq!(input.context.as_ref().unwrap().address(), address);
        assert_eq!(input.budget.as_ref().unwrap().identity(), budget_identity);
        assert_eq!(
            machine.start(&activation, input, &[]).unwrap(),
            super::super::ActivationStop::Returned
        );
    })
    .join()
    .unwrap();
}

#[test]
fn foreign_world_detachment_refuses_without_consuming_the_prepared_activation() {
    let fixture = Fixture::new();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), host_effect_body());
    let inputs = bodies.execution_inputs(&fixture.image());
    let mut original = Machine::new().unwrap();
    let activation = original
        .prepare_start(start_input(Rc::clone(&inputs), key(1)))
        .unwrap();
    let identity = activation.identity(&original).unwrap();
    let mut other = Machine::new().unwrap();
    let refused = other.detach_unentered(activation).unwrap_err();
    assert_eq!(*refused.reason, super::super::StartRefusal::WrongWorld);
    assert_eq!(refused.input.identity(&original), Ok(identity));
    assert!(refused.input.check_start(&original).is_ok());
    let unentered = original.detach_unentered(*refused.input).unwrap();
    let refused = unentered.install(&mut other).unwrap_err();
    assert_eq!(*refused.reason, super::super::StartRefusal::WrongWorld);
    let (local, activation, _) = refused.input.into_local();
    assert_eq!(activation.identity(&local), Ok(identity));
    assert!(activation.check_start(&local).is_ok());
}
