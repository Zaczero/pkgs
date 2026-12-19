use jai_jir::{BinderInputKey, BlockId, PlaceId};

use super::*;
use crate::machine::{
    Activation, ActivationStop, BinderInputReply, BinderWaitDescriptor, ExecutionArgument,
    ResumeInput, ResumeRequest,
};

#[test]
fn argument_overlay_preserves_unwritten_lanes() {
    let base = ExecutionArgument::scalar(&[1, 2, 3, 4]).unwrap();
    let mut partial = jai_memory::Representation::<()>::uninitialized(4).unwrap();
    drop(partial.write_initialized(1..3, &[8, 9]).unwrap());
    let writes = ExecutionArgument::copy_reference_free(&partial).unwrap();
    let result = base.overlay_initialized(&writes).unwrap();
    assert_eq!(result.representation().initialized_bytes(0..4).unwrap(), &[
        1, 8, 9, 4
    ]);
    assert!(
        base.overlay_initialized(&ExecutionArgument::scalar(&[0]).unwrap())
            .is_err()
    );
}

struct InputFixture {
    fixture: Fixture,
    ty: TypeId,
    key: ExecutableBodyKey,
    binder: BinderInputKey,
}

impl InputFixture {
    fn new() -> Self {
        let mut fixture = Fixture::new();
        let ty = fixture.primitive(PrimitiveType::S64);
        let provider = jai_semantic_model::ExecutableProviderDeclaration {
            source: jai_semantic_model::ExecutableSourceIdentity {
                owner: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
                    unit: jai_base::UnitId(91),
                    instance: jai_base::UnitInstanceFingerprint([13; 32]),
                }),
                revision: jai_base::SourceRevision(7),
            },
            declaration_slot: 31,
            declaration_fingerprint: [27; 32],
        };
        let key = ExecutableBodyKey::from(jai_jir::ExecutableBodyIdentity {
            universe: fixture.stores.universe_id(),
            origin: jai_jir::ExecutableBodyOrigin::Declaration {
                provider,
                body_slot: 0,
                body_fingerprint: [39; 32],
            },
            stage: jai_jir::ExecutableStage::CompileTime,
            specialization: None,
        });
        Self {
            fixture,
            ty,
            key,
            binder: BinderInputKey {
                provider,
                parameter: jai_jir::BinderInputIdentity::Generic(
                    jai_semantic_model::GenericParameterId([19; 32]),
                ),
            },
        }
    }

    fn builder(&self, returns: Vec<TypeId>) -> (FunctionBuilder, BlockId, PlaceId) {
        let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), returns));
        builder.set_runtime(false);
        let block = builder.create_block();
        let place = builder.add_binder_input_place(self.ty, 8, self.binder);
        builder.append_alloc_stack(block, place, None).unwrap();
        (builder, block, place)
    }

    fn integer(
        &mut self,
        builder: &mut FunctionBuilder,
        block: BlockId,
        value: i64,
    ) -> jai_jir::ValueId {
        let constant = self.fixture.integer(value);
        builder
            .append_constant(block, self.ty, constant, None)
            .unwrap()
    }

    fn finish(
        self,
        function: Function,
    ) -> (Rc<dyn super::super::ExecutionInputs>, ExecutableBodyKey) {
        let key = self.key.clone();
        let image = jai_jir::FrozenSemanticImage::from_functions(
            self.fixture.stores.finish(),
            TargetSpec::linux_x86_64(),
            jai_semantic_model::MetadataOwnerId(1),
            std::iter::empty(),
            std::iter::empty(),
            [&function],
        )
        .unwrap();
        let graph = jai_jir::ExecutableGraph::new(
            std::collections::BTreeMap::from([(key.clone(), function)]),
            std::collections::BTreeMap::new(),
            std::collections::BTreeMap::new(),
            std::collections::BTreeSet::from([key.clone()]),
        )
        .unwrap();
        let program = Arc::new(
            jai_jir::CertifiedJirProgram::seal(
                graph,
                image,
                jai_jir::JirRootKind::Program { entry: key.clone() },
                jai_jir::JirCertificationIdentity {
                    universe: key.universe,
                    target: TargetSpec::linux_x86_64(),
                    execution_owner: jai_semantic_model::MetadataOwnerId(1),
                },
                jai_jir::JirCapabilitySet::compile_time_vm(),
                None,
            )
            .unwrap(),
        );
        let executable: Arc<dyn super::super::ExecutableImage> = program;
        let inputs = super::super::ExecutableInputProduct::new(
            executable,
            None,
            TargetSpec::linux_x86_64(),
            Some(jai_base::SourceOwnerIdentity::Instance(jai_base::UnitId(
                91,
            ))),
            key.clone(),
            None,
        );
        (Rc::new(inputs), key)
    }
}

fn start(
    machine: &mut Machine,
    inputs: Rc<dyn super::super::ExecutionInputs>,
    entry: ExecutableBodyKey,
) -> (Activation, ActivationStop) {
    let input = super::start_input(inputs, entry);
    let activation = machine.prepare_start(input.clone()).unwrap();
    let stop = machine.start(&activation, input, &[]).unwrap();
    assert_ne!(
        stop,
        ActivationStop::Failed,
        "test activation failed to start: {:?}",
        activation.observe(machine).unwrap().fault
    );
    (activation, stop)
}

fn wait(stop: ActivationStop) -> BinderWaitDescriptor {
    let ActivationStop::BinderInput(wait) = stop else {
        panic!("expected binder input, got {stop:?}")
    };
    wait
}

fn request(
    inputs: &Rc<dyn super::super::ExecutionInputs>,
    reply: BinderInputReply,
) -> ResumeRequest {
    ResumeRequest {
        expected_program: inputs.incarnation(),
        input: ResumeInput::BinderInput(Box::new(reply)),
    }
}

fn answer(
    machine: &mut Machine,
    inputs: &Rc<dyn super::super::ExecutionInputs>,
    wait: &BinderWaitDescriptor,
    value: i64,
) -> ResumeRequest {
    let value = machine
        .argument(
            &inputs.image(),
            inputs,
            wait.storage_type(),
            &ConstantValue::Integer(value.into()),
        )
        .unwrap();
    request(inputs, BinderInputReply::new(wait, wait.key(), value))
}

fn returned_i64(machine: &Machine, activation: &Activation) -> i64 {
    i64::from_le_bytes(
        activation
            .observe(machine)
            .unwrap()
            .returned
            .unwrap()
            .bytes(0)
            .unwrap()
            .try_into()
            .unwrap(),
    )
}

fn load_binder_body(
    fixture: InputFixture,
) -> (Rc<dyn super::super::ExecutionInputs>, ExecutableBodyKey) {
    let (mut builder, block, place) = fixture.builder(vec![fixture.ty]);
    let loaded = builder.append_load(block, place, None).unwrap();
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![loaded],
            },
            None,
        )
        .unwrap();
    fixture.finish(builder.finish().unwrap())
}

#[test]
fn binder_read_resumes_after_output_without_repeating_it() {
    let mut fixture = InputFixture::new();
    let boolean = fixture
        .fixture
        .stores
        .types
        .intern(Type::Primitive(PrimitiveType::Bool));
    let (mut builder, entry, place) = fixture.builder(vec![boolean]);
    let resume = builder.create_block();
    builder
        .set_terminator(
            entry,
            Terminator::HostEffect(Box::new(jai_jir::HostEffect {
                request: jai_comptime_protocol::HostEffectRequest::Output {
                    bytes: b"before-input".to_vec(),
                    error: false,
                },
                arguments: Vec::new(),
                result: None,
                additional_results: Vec::new(),
                resume,
                resume_arguments: Vec::new(),
            })),
            None,
        )
        .unwrap();
    let loaded = builder.append_load(resume, place, None).unwrap();
    let expected = fixture.integer(&mut builder, resume, 73);
    let compared = builder
        .append_compare(resume, boolean, loaded, expected, CompareOp::Equal, None)
        .unwrap();
    builder
        .set_terminator(
            resume,
            Terminator::Return {
                values: vec![compared],
            },
            None,
        )
        .unwrap();
    let (inputs, entry) = fixture.finish(builder.finish().unwrap());
    let mut machine = Machine::new().unwrap();
    let (activation, stop) = start(&mut machine, Rc::clone(&inputs), entry);
    let ActivationStop::HostEffect(host) = stop else {
        panic!("the program first waits for its output reply")
    };
    let jai_comptime_protocol::HostEffectRequest::Output { bytes, .. } = host.request else {
        panic!("the first host effect is output")
    };
    assert_eq!(bytes, b"before-input");
    *host.reply_slot.try_write().unwrap() = Some(jai_comptime_protocol::HostCompletion::Returned(
        Ok(jai_comptime_protocol::HostEffectResult::Output {
            bytes_written: bytes.len() as u64,
        }),
    ));
    let binder_wait = wait(
        machine
            .advance(&activation, ResumeRequest {
                expected_program: inputs.incarnation(),
                input: ResumeInput::ApplyCapturedReply,
            })
            .unwrap(),
    );
    let reply = answer(&mut machine, &inputs, &binder_wait, 73);

    assert_eq!(
        machine.advance(&activation, reply).unwrap(),
        ActivationStop::Returned
    );
    assert_eq!(
        activation
            .observe(&machine)
            .unwrap()
            .returned
            .unwrap()
            .bytes(0)
            .unwrap(),
        &[1]
    );
}

#[test]
fn an_old_binder_read_ticket_cannot_answer_the_next_read() {
    let fixture = InputFixture::new();
    let (mut builder, block, first_place) = fixture.builder(vec![fixture.ty, fixture.ty]);
    let first = builder.append_load(block, first_place, None).unwrap();
    let second_place = builder.add_binder_input_place(fixture.ty, 8, fixture.binder);
    builder
        .append_alloc_stack(block, second_place, None)
        .unwrap();
    let second = builder.append_load(block, second_place, None).unwrap();
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![first, second],
            },
            None,
        )
        .unwrap();
    let (inputs, entry) = fixture.finish(builder.finish().unwrap());
    let mut machine = Machine::new().unwrap();
    let (activation, stop) = start(&mut machine, Rc::clone(&inputs), entry);
    let first_wait = wait(stop);
    let first_reply = answer(&mut machine, &inputs, &first_wait, 151);
    let second_wait = wait(machine.advance(&activation, first_reply.clone()).unwrap());
    assert_ne!(first_wait, second_wait);

    assert_eq!(
        *machine
            .advance(&activation, first_reply)
            .unwrap_err()
            .reason,
        super::super::ResumeRefusal::WrongBinderRead
    );
    assert_eq!(
        activation.observe(&machine).unwrap().stop,
        Some(ActivationStop::BinderInput(second_wait.clone()))
    );
    let second_reply = answer(&mut machine, &inputs, &second_wait, 151);
    assert_eq!(
        machine.advance(&activation, second_reply).unwrap(),
        ActivationStop::Returned
    );
    let returned = activation.observe(&machine).unwrap().returned.unwrap();
    assert_eq!(
        i64::from_le_bytes(returned.bytes(0).unwrap().try_into().unwrap()),
        151
    );
    assert_eq!(
        i64::from_le_bytes(returned.bytes(1).unwrap().try_into().unwrap()),
        151
    );
}

#[test]
fn refused_binder_reply_preserves_the_wait_for_a_correct_retry() {
    let (inputs, entry) = load_binder_body(InputFixture::new());
    let mut machine = Machine::new().unwrap();
    let (activation, stop) = start(&mut machine, Rc::clone(&inputs), entry);
    let wait = wait(stop);
    let untyped = ExecutionArgument::scalar(&137_i64.to_le_bytes()).unwrap();
    let mut wrong_program = answer(&mut machine, &inputs, &wait, 137);
    wrong_program.expected_program = Some(jai_jir::JirProgramIncarnation::fresh());
    let value = machine
        .argument(
            &inputs.image(),
            &inputs,
            wait.storage_type(),
            &ConstantValue::Integer(137.into()),
        )
        .unwrap();
    let mut wrong_key = wait.key();
    wrong_key.parameter =
        jai_jir::BinderInputIdentity::Generic(jai_semantic_model::GenericParameterId([99; 32]));
    let wrong_binder = request(&inputs, BinderInputReply::new(&wait, wrong_key, value));

    assert_eq!(
        *machine
            .advance(
                &activation,
                request(&inputs, BinderInputReply::new(&wait, wait.key(), untyped))
            )
            .unwrap_err()
            .reason,
        super::super::ResumeRefusal::WrongInputType
    );
    for (request, refusal) in [
        (wrong_program, super::super::ResumeRefusal::WrongProgram),
        (wrong_binder, super::super::ResumeRefusal::WrongBinder),
    ] {
        assert_eq!(
            *machine.advance(&activation, request).unwrap_err().reason,
            refusal
        );
        assert_eq!(
            activation.observe(&machine).unwrap().stop,
            Some(ActivationStop::BinderInput(wait.clone()))
        );
    }
    assert_eq!(
        activation.observe(&machine).unwrap().stop,
        Some(ActivationStop::BinderInput(wait.clone()))
    );
    let correct = answer(&mut machine, &inputs, &wait, 137);
    assert_eq!(
        machine.advance(&activation, correct).unwrap(),
        ActivationStop::Returned
    );
    assert_eq!(returned_i64(&machine, &activation), 137);
}

#[test]
fn admitted_binder_reply_checks_extent_and_keeps_the_wait_ticket() {
    let (inputs, entry) = load_binder_body(InputFixture::new());
    let mut machine = Machine::new().unwrap();
    let (activation, stop) = start(&mut machine, Rc::clone(&inputs), entry);
    let wait = wait(stop);
    let wrong_extent = ExecutionArgument::scalar(&[1]).unwrap();
    assert!(machine.binder_input_reply(&wait, wrong_extent).is_err());
    assert_eq!(
        activation.observe(&machine).unwrap().stop,
        Some(ActivationStop::BinderInput(wait.clone()))
    );
    let value = ExecutionArgument::scalar(&137_i64.to_le_bytes()).unwrap();
    let reply = machine.binder_input_reply(&wait, value).unwrap();
    assert_eq!(
        machine
            .advance(&activation, request(&inputs, reply))
            .unwrap(),
        ActivationStop::Returned
    );
    assert_eq!(returned_i64(&machine, &activation), 137);
}

#[test]
fn retiring_a_binder_wait_expires_its_input_storage_and_rejects_late_replies() {
    let (inputs, entry) = load_binder_body(InputFixture::new());
    let mut machine = Machine::new().unwrap();
    let (activation, stop) = start(&mut machine, Rc::clone(&inputs), entry);
    let wait = wait(stop);
    let reply = answer(&mut machine, &inputs, &wait, 163);
    let source = wait.demand.root.clone();

    machine.retire(&activation).unwrap();
    assert!(
        machine
            .memory
            .retained_domain()
            .read_reference(&source, 8)
            .is_err()
    );
    assert_eq!(
        *machine.advance(&activation, reply).unwrap_err().reason,
        super::super::ResumeRefusal::Retired
    );
}

#[test]
fn a_binder_read_inside_a_c_callback_is_refused_after_returning_to_c() {
    let fixture = InputFixture::new();
    let mut callback_signature = signature(Vec::new(), vec![fixture.ty]);
    callback_signature.calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
    callback_signature.compile_time_only = true;
    let mut builder = FunctionBuilder::new(SignatureId(1), callback_signature);
    builder.set_runtime(false);
    let block = builder.create_block();
    let place = builder.add_binder_input_place(fixture.ty, 8, fixture.binder);
    builder.append_alloc_stack(block, place, None).unwrap();
    let value = builder.append_load(block, place, None).unwrap();
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    let (inputs, entry) = fixture.finish(builder.finish().unwrap());
    let mut machine = Machine::new().unwrap();
    let address = machine
        .procedure_address(&inputs, &entry, "binder_callback")
        .unwrap();
    // SAFETY: the declared procedure shape is contextless C () -> s64.
    let callback: unsafe extern "C" fn() -> i64 = unsafe { std::mem::transmute(address) };
    let returned_to_c = std::cell::Cell::new(false);
    let returned = machine
        .call_native_function(None, jai_engine::RuntimeCheckMode::NONFATAL, &[], || {
            // SAFETY: the retained callback has the declared C signature and
            // remains live for this machine's native publication.
            let value = unsafe { callback() };
            assert_eq!(value, 0);
            returned_to_c.set(true);
        })
        .unwrap();

    assert!(returned_to_c.get());
    let Some(super::super::callback::Trap::Fault(fault)) = returned.trap else {
        panic!("the callback binder wait must fail when the callback returns to C")
    };
    assert!(
        fault
            .message
            .contains("a pending compile-time input is not available during a C callback"),
        "{}",
        fault.message
    );
    assert!(fault.trace.iter().any(|frame| frame.body() == &entry));
}

#[test]
fn a_store_through_a_copied_alias_satisfies_the_binder_input() {
    let mut fixture = InputFixture::new();
    let pointer = fixture.fixture.stores.types.intern(Type::Pointer {
        pointee: fixture.ty,
        typed: true,
    });
    let (mut builder, block, place) = fixture.builder(vec![fixture.ty]);
    let address = builder
        .append_address_of(block, pointer, place, None)
        .unwrap();
    let alias = builder.add_stack_place(pointer, 8);
    builder.append_alloc_stack(block, alias, None).unwrap();
    builder.append_store(block, alias, address, None).unwrap();
    let copied_alias = builder.append_load(block, alias, None).unwrap();
    let destination = builder
        .append_project_dereference(block, copied_alias, fixture.ty, 8, None)
        .unwrap();
    let value = fixture.integer(&mut builder, block, 109);
    builder
        .append_store(block, destination, value, None)
        .unwrap();
    let loaded = builder.append_load(block, place, None).unwrap();
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![loaded],
            },
            None,
        )
        .unwrap();
    let (inputs, entry) = fixture.finish(builder.finish().unwrap());
    let mut machine = Machine::new().unwrap();
    let (activation, stop) = start(&mut machine, inputs, entry);

    assert_eq!(stop, ActivationStop::Returned);
    assert_eq!(returned_i64(&machine, &activation), 109);
}

#[test]
fn observing_an_unread_binder_does_not_request_its_input() {
    let fixture = InputFixture::new();
    let (mut builder, block, place) = fixture.builder(vec![fixture.ty]);
    let observed = builder.append_observe_binder(block, place, None).unwrap();
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![observed],
            },
            None,
        )
        .unwrap();
    let (inputs, entry) = fixture.finish(builder.finish().unwrap());
    let mut machine = Machine::new().unwrap();
    let (activation, stop) = start(&mut machine, inputs, entry);
    assert_eq!(stop, ActivationStop::Returned);
    let returned = activation.observe(&machine).unwrap().returned.unwrap();
    assert_eq!(
        returned.value_initialization(0).unwrap(),
        jai_memory::InitializationState::Uninitialized
    );
}

#[test]
fn observing_a_written_binder_preserves_its_value() {
    let mut fixture = InputFixture::new();
    let (mut builder, block, place) = fixture.builder(vec![fixture.ty]);
    let value = fixture.integer(&mut builder, block, 109);
    builder.append_store(block, place, value, None).unwrap();
    let observed = builder.append_observe_binder(block, place, None).unwrap();
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![observed],
            },
            None,
        )
        .unwrap();
    let (inputs, entry) = fixture.finish(builder.finish().unwrap());
    let mut machine = Machine::new().unwrap();
    let (activation, stop) = start(&mut machine, inputs, entry);
    assert_eq!(stop, ActivationStop::Returned);
    assert_eq!(returned_i64(&machine, &activation), 109);
}

#[test]
fn observing_partial_binder_writes_preserves_the_later_input_demand() {
    let mut fixture = InputFixture::new();
    let byte = fixture.fixture.primitive(PrimitiveType::U8);
    let pointer = fixture.fixture.stores.types.intern(Type::Pointer {
        pointee: fixture.ty,
        typed: true,
    });
    let byte_pointer = fixture.fixture.stores.types.intern(Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let (mut builder, block, place) = fixture.builder(vec![fixture.ty, fixture.ty]);
    let address = builder
        .append_address_of(block, pointer, place, None)
        .unwrap();
    let cast = builder
        .append_cast(block, byte_pointer, address, CastKind::Pointer, None)
        .unwrap();
    let destination = builder
        .append_project_dereference(block, cast, byte, 1, None)
        .unwrap();
    let constant = fixture.fixture.integer(0x7D);
    let value = builder
        .append_constant(block, byte, constant, None)
        .unwrap();
    builder
        .append_store(block, destination, value, None)
        .unwrap();
    let observed = builder.append_observe_binder(block, place, None).unwrap();
    let loaded = builder.append_load(block, place, None).unwrap();
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![observed, loaded],
            },
            None,
        )
        .unwrap();
    let (inputs, entry) = fixture.finish(builder.finish().unwrap());
    let mut machine = Machine::new().unwrap();
    let (activation, stop) = start(&mut machine, Rc::clone(&inputs), entry);
    let wait = wait(stop);
    let reply = answer(&mut machine, &inputs, &wait, 0x1122334455667788);
    assert_eq!(
        machine.advance(&activation, reply).unwrap(),
        ActivationStop::Returned
    );
    let returned = activation.observe(&machine).unwrap().returned.unwrap();
    assert_eq!(
        returned.value_initialization(0).unwrap(),
        jai_memory::InitializationState::PartiallyInitialized
    );
    assert_eq!(
        i64::from_le_bytes(returned.bytes(1).unwrap().try_into().unwrap()),
        0x112233445566777D
    );
}

#[test]
fn argument_overlay_retains_both_returned_stack_owners() {
    let mut fixture = InputFixture::new();
    let byte = fixture.fixture.primitive(PrimitiveType::U8);
    let pointer = fixture.fixture.stores.types.intern(Type::Pointer {
        pointee: fixture.ty,
        typed: true,
    });
    let byte_pointer = fixture.fixture.stores.types.intern(Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let (mut builder, block, place) = fixture.builder(vec![fixture.ty, fixture.ty]);
    let address = builder
        .append_address_of(block, pointer, place, None)
        .unwrap();
    let cast = builder
        .append_cast(block, byte_pointer, address, CastKind::Pointer, None)
        .unwrap();
    let destination = builder
        .append_project_dereference(block, cast, byte, 1, None)
        .unwrap();
    let constant = fixture.fixture.integer(0x7D);
    let value = builder
        .append_constant(block, byte, constant, None)
        .unwrap();
    builder
        .append_store(block, destination, value, None)
        .unwrap();
    let observed = builder.append_observe_binder(block, place, None).unwrap();
    let loaded = builder.append_load(block, place, None).unwrap();
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![observed, loaded],
            },
            None,
        )
        .unwrap();
    let (inputs, entry) = fixture.finish(builder.finish().unwrap());
    let mut machine = Machine::new().unwrap();

    let mut outputs = Vec::new();
    for _ in 0..2 {
        let (activation, stop) = start(&mut machine, Rc::clone(&inputs), entry.clone());
        let wait = wait(stop);
        let reply = answer(&mut machine, &inputs, &wait, 0x1122334455667788);
        assert_eq!(
            machine.advance(&activation, reply).unwrap(),
            ActivationStop::Returned
        );
        outputs.push(activation.observe(&machine).unwrap().returned.unwrap());
    }
    let base = ExecutionArgument::returned(
        super::super::MachineValue::new(Arc::clone(&outputs[0]), 1).unwrap(),
    );
    let writes = ExecutionArgument::returned(
        super::super::MachineValue::new(Arc::clone(&outputs[1]), 0).unwrap(),
    );
    let combined = base.overlay_initialized(&writes).unwrap();
    drop(base);
    drop(writes);
    drop(outputs);
    assert_eq!(combined.returned_stacks().len(), 2);
    assert_eq!(
        i64::from_le_bytes(
            combined
                .representation()
                .initialized_bytes(0..8)
                .unwrap()
                .try_into()
                .unwrap()
        ),
        0x112233445566777D
    );
}

#[test]
fn a_partial_alias_write_survives_the_missing_binder_bytes() {
    let mut fixture = InputFixture::new();
    let byte = fixture.fixture.primitive(PrimitiveType::U8);
    let pointer = fixture.fixture.stores.types.intern(Type::Pointer {
        pointee: fixture.ty,
        typed: true,
    });
    let byte_pointer = fixture.fixture.stores.types.intern(Type::Pointer {
        pointee: byte,
        typed: true,
    });
    let (mut builder, block, place) = fixture.builder(vec![fixture.ty]);
    let address = builder
        .append_address_of(block, pointer, place, None)
        .unwrap();
    let cast = builder
        .append_cast(block, byte_pointer, address, CastKind::Pointer, None)
        .unwrap();
    let destination = builder
        .append_project_dereference(block, cast, byte, 1, None)
        .unwrap();
    let constant = fixture.fixture.integer(0x7D);
    let value = builder
        .append_constant(block, byte, constant, None)
        .unwrap();
    builder
        .append_store(block, destination, value, None)
        .unwrap();
    let loaded = builder.append_load(block, place, None).unwrap();
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![loaded],
            },
            None,
        )
        .unwrap();
    let (inputs, entry) = fixture.finish(builder.finish().unwrap());
    let mut machine = Machine::new().unwrap();
    let (activation, stop) = start(&mut machine, Rc::clone(&inputs), entry);
    let wait = wait(stop);

    let correct = answer(&mut machine, &inputs, &wait, 0x1122334455667788);
    assert_eq!(
        machine.advance(&activation, correct).unwrap(),
        ActivationStop::Returned
    );
    assert_eq!(returned_i64(&machine, &activation), 0x112233445566777D);
}

#[test]
fn answered_binder_storage_can_be_read_again_and_overwritten_normally() {
    let mut fixture = InputFixture::new();
    let (mut builder, block, place) = fixture.builder(vec![fixture.ty, fixture.ty]);
    let first = builder.append_load(block, place, None).unwrap();
    let second = builder.append_load(block, place, None).unwrap();
    let sum = builder
        .append_binary(
            block,
            fixture.ty,
            first,
            second,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    let replacement = fixture.integer(&mut builder, block, 223);
    builder
        .append_store(block, place, replacement, None)
        .unwrap();
    let last = builder.append_load(block, place, None).unwrap();
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![sum, last],
            },
            None,
        )
        .unwrap();
    let (inputs, entry) = fixture.finish(builder.finish().unwrap());
    let mut machine = Machine::new().unwrap();
    let (activation, stop) = start(&mut machine, Rc::clone(&inputs), entry);
    let wait = wait(stop);
    let reply = answer(&mut machine, &inputs, &wait, 227);
    assert_eq!(
        machine.advance(&activation, reply).unwrap(),
        ActivationStop::Returned
    );
    let returned = activation.observe(&machine).unwrap().returned.unwrap();
    assert_eq!(
        i64::from_le_bytes(returned.bytes(0).unwrap().try_into().unwrap()),
        454
    );
    assert_eq!(
        i64::from_le_bytes(returned.bytes(1).unwrap().try_into().unwrap()),
        223
    );
}

#[test]
fn array_descriptor_element_load_resumes_the_original_indexed_operation() {
    let mut fixture = InputFixture::new();
    let integer = fixture.ty;
    let pointer = fixture.fixture.stores.types.intern(Type::Pointer {
        pointee: integer,
        typed: true,
    });
    fixture.ty = fixture
        .fixture
        .stores
        .types
        .intern(Type::ArrayView { element: integer });
    let mut machine = Machine::new().unwrap();
    let storage = machine.memory.allocate(8, 8).unwrap();
    machine
        .memory
        .write(storage.address(), &239_i64.to_le_bytes())
        .unwrap();
    let data = fixture
        .fixture
        .stores
        .constants
        .intern(ConstantValue::AbsolutePointer {
            ty: pointer,
            address: storage.address().into(),
        });
    let descriptor = ConstantValue::ArrayDescriptor {
        ty: fixture.ty,
        data,
        count: 1.into(),
        capacity: None,
    };
    let (mut builder, block, root) = fixture.builder(vec![integer]);
    let index = fixture
        .fixture
        .stores
        .constants
        .intern(ConstantValue::Integer(0.into()));
    let index = builder
        .append_constant(block, integer, index, None)
        .unwrap();
    let element = builder
        .append_project_index_at(block, root, index, integer, 8, true, None)
        .unwrap();
    let loaded = builder.append_load(block, element, None).unwrap();
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![loaded],
            },
            None,
        )
        .unwrap();
    let (inputs, entry) = fixture.finish(builder.finish().unwrap());
    let (activation, stop) = start(&mut machine, Rc::clone(&inputs), entry);
    let wait = wait(stop);
    let argument = machine
        .argument(&inputs.image(), &inputs, wait.storage_type(), &descriptor)
        .unwrap();
    let reply = request(&inputs, BinderInputReply::new(&wait, wait.key(), argument));
    assert_eq!(
        machine.advance(&activation, reply).unwrap(),
        ActivationStop::Returned
    );
    assert_eq!(returned_i64(&machine, &activation), 239);
}

#[test]
fn array_descriptor_argument_rejects_unrepresentable_capacity() {
    let mut fixture = InputFixture::new();
    let element = fixture.fixture.primitive(PrimitiveType::U8);
    let pointer = fixture.fixture.stores.types.intern(Type::Pointer {
        pointee: element,
        typed: true,
    });
    let array = fixture
        .fixture
        .stores
        .types
        .intern(Type::ResizableArray { element });
    let data = fixture.fixture.stores.constants.intern(ConstantValue::Null);
    fixture.ty = array;
    let (mut builder, block, place) = fixture.builder(vec![array]);
    builder.append_constant(block, pointer, data, None).unwrap();
    let loaded = builder.append_load(block, place, None).unwrap();
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![loaded],
            },
            None,
        )
        .unwrap();
    let (inputs, _) = fixture.finish(builder.finish().unwrap());
    let mut machine = Machine::new().unwrap();

    let descriptor = |capacity| ConstantValue::ArrayDescriptor {
        ty: array,
        data,
        count: 0.into(),
        capacity,
    };
    let valid = machine
        .argument(&inputs.image(), &inputs, array, &descriptor(Some(5.into())))
        .unwrap();
    assert_eq!(
        valid.representation().initialized_bytes(16..24).unwrap(),
        &5_u64.to_le_bytes()
    );
    for capacity in [(-1).into(), num_bigint::BigInt::from(u64::MAX) + 1u8] {
        let error = machine
            .argument(&inputs.image(), &inputs, array, &descriptor(Some(capacity)))
            .unwrap_err();
        assert_eq!(error.to_string(), "array constant capacity out of range");
    }
}

#[test]
fn initialized_value_fields_do_not_leave_a_padding_read_demand() {
    let mut fixture = InputFixture::new();
    let integer = fixture.ty;
    let byte = fixture.fixture.primitive(PrimitiveType::U8);
    let definition = fixture
        .fixture
        .stores
        .aggregates
        .declare(jai_semantic_model::AggregateKey {
            kind: jai_semantic_model::AggregateKind::Struct,
            qualified_name: "Padded".into(),
            source_fingerprint: 92,
        });
    let mut fields = jai_semantic_model::MemberProductBuilder::new();
    for (ordinal, (name, ty)) in [("small", byte), ("large", integer)]
        .into_iter()
        .enumerate()
    {
        let identity = jai_semantic_model::AggregateMemberId {
            source: jai_semantic_model::AggregateSourceId::new(92, jai_base::TextRange::new(0, 32)),
            range: jai_base::TextRange::new(ordinal * 8, ordinal * 8 + 7),
            ordinal: ordinal as u32,
        };
        fields
            .push(jai_semantic_model::AggregateMemberRecord::compiler_owned(
                identity,
                name.to_owned(),
                jai_semantic_model::ResolvedField {
                    ty,
                    initialization: jai_semantic_model::FieldInitialization::ExplicitNoInit,
                    union_tag: None,
                    layout: jai_semantic_model::AggregateMemberLayout {
                        alignment: None,
                        placement: jai_semantic_model::AggregateMemberPlacement::Absent,
                    },
                    exposure: jai_semantic_model::AggregateMemberExposure::Direct,
                },
            ))
            .unwrap();
    }
    let aggregate = fixture
        .fixture
        .stores
        .aggregates
        .get_mut(definition)
        .unwrap();
    aggregate.source_complete = true;
    aggregate.set_resolved_fields(fields.finish());
    aggregate.set_associated_declarations(
        jai_semantic_model::MemberProductBuilder::<jai_semantic_model::AggregateDeclaration>::new()
            .finish(),
    );
    assert!(aggregate.field_records().is_ok());
    fixture.ty = fixture.fixture.stores.types.intern(Type::Aggregate {
        definition,
        arguments: Vec::new(),
    });
    let (mut builder, block, root) = fixture.builder(vec![integer]);
    let mut large = None;
    for (name, ty, offset, value) in [("small", byte, 0, 29), ("large", integer, 8, 211)] {
        let field = builder
            .append_project_member(
                block,
                root,
                jai_jir::MemberProjection::new(name, ty, offset),
                None,
            )
            .unwrap();
        let constant = fixture.fixture.integer(value);
        let value = builder.append_constant(block, ty, constant, None).unwrap();
        builder.append_store(block, field, value, None).unwrap();
        if name == "large" {
            large = Some(field);
        }
    }
    builder.append_load(block, root, None).unwrap();
    let value = builder.append_load(block, large.unwrap(), None).unwrap();
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    let (inputs, entry) = fixture.finish(builder.finish().unwrap());
    let mut machine = Machine::new().unwrap();
    let (activation, stop) = start(&mut machine, inputs, entry);
    assert_eq!(stop, ActivationStop::Returned);
    assert_eq!(returned_i64(&machine, &activation), 211);
}

#[test]
fn native_pointee_preflight_does_not_replay_a_call_after_binder_wait() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    static CALLS: AtomicUsize = AtomicUsize::new(0);

    /// # Safety
    /// `pointer` must be aligned, initialized and readable for one i64.
    unsafe extern "C" fn native_read(pointer: *const i64) -> i64 {
        CALLS.fetch_add(1, Ordering::SeqCst);
        // SAFETY: the JIR call keeps the pointed-to allocation live until C returns.
        unsafe { *pointer }
    }

    for binder_pointee in [true, false] {
        CALLS.store(0, Ordering::SeqCst);
        let mut fixture = InputFixture::new();
        let pointer = fixture.fixture.stores.types.intern(Type::Pointer {
            pointee: fixture.ty,
            typed: true,
        });
        let procedure = fixture.fixture.stores.types.intern(Type::Procedure {
            parameters: vec![jai_semantic_model::ProcedureParameter {
                name: None,
                ty: pointer,
                default_source: None,
                using: false,
                policy: jai_semantic_model::ProcedureParameterPolicy::Runtime,
            }],
            returns: vec![fixture.ty],
            return_names: vec![None],
            directives: Default::default(),
            must_returns: vec![false],
            generic_parameters: Vec::new(),
            calling_convention: jai_semantic_model::CallingConvention::C,
            context: false,
            variadic_parameter: None,
            specialization_key: Vec::new(),
        });
        let (mut builder, block, binder_place) = fixture.builder(vec![fixture.ty, fixture.ty]);
        let pointee = if binder_pointee {
            binder_place
        } else {
            let place = builder.add_stack_place(fixture.ty, 8);
            builder.append_alloc_stack(block, place, None).unwrap();
            let value = fixture.integer(&mut builder, block, 41);
            builder.append_store(block, place, value, None).unwrap();
            place
        };
        let address = builder
            .append_address_of(block, pointer, pointee, None)
            .unwrap();
        let function_constant =
            fixture
                .fixture
                .stores
                .constants
                .intern(ConstantValue::AbsolutePointer {
                    ty: procedure,
                    address: (native_read as *const () as usize as u64).into(),
                });
        let function = builder
            .append_constant(block, procedure, function_constant, None)
            .unwrap();
        let mut native_signature = signature(vec![pointer], vec![fixture.ty]);
        native_signature.calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
        builder.register_signature(SignatureId(2), native_signature);
        let called = builder
            .append_call(
                block,
                Callee::Indirect {
                    value: function,
                    signature: SignatureId(2),
                },
                vec![address],
                None,
                jai_base::Inlining::Automatic,
            )
            .unwrap()[0];
        let loaded = builder.append_load(block, binder_place, None).unwrap();
        builder
            .set_terminator(
                block,
                Terminator::Return {
                    values: vec![loaded, called],
                },
                None,
            )
            .unwrap();

        let (inputs, entry) = fixture.finish(builder.finish().unwrap());
        let mut machine = Machine::new().unwrap();
        let (activation, stop) = start(&mut machine, Rc::clone(&inputs), entry);
        let wait = wait(stop);
        assert_eq!(CALLS.load(Ordering::SeqCst), usize::from(!binder_pointee));
        let reply = answer(&mut machine, &inputs, &wait, 197);
        assert_eq!(
            machine.advance(&activation, reply).unwrap(),
            ActivationStop::Returned
        );
        let returned = activation.observe(&machine).unwrap().returned.unwrap();
        assert_eq!(
            i64::from_le_bytes(returned.bytes(0).unwrap().try_into().unwrap()),
            197
        );
        assert_eq!(
            i64::from_le_bytes(returned.bytes(1).unwrap().try_into().unwrap()),
            if binder_pointee { 197 } else { 41 }
        );
        assert_eq!(CALLS.load(Ordering::SeqCst), 1);
    }
}

#[test]
fn indexed_compound_store_keeps_the_selected_element_across_an_rhs_wait_and_rebind() {
    let mut fixture = InputFixture::new();
    let int = fixture.ty;
    let array = fixture.fixture.types.intern(Type::FixedArray {
        element: int,
        length: 1,
    });
    let view = fixture
        .fixture
        .types
        .intern(Type::ArrayView { element: int });
    let (mut builder, block, rhs_input) = fixture.builder(vec![int, int]);
    let zero = fixture.integer(&mut builder, block, 0);
    let mut backing = |initial| {
        let storage = builder.add_stack_place(array, 8);
        builder.append_alloc_stack(block, storage, None).unwrap();
        let element = builder
            .append_project_index_at(block, storage, zero, int, 8, true, None)
            .unwrap();
        let initial = fixture.integer(&mut builder, block, initial);
        builder.append_store(block, element, initial, None).unwrap();
        let descriptor = builder
            .append_array_view_from_place(block, view, storage, None)
            .unwrap();
        (element, descriptor)
    };
    let (first, original) = backing(17);
    let (second, replacement) = backing(29);
    let live = builder.add_stack_place(view, 8);
    builder.append_alloc_stack(block, live, None).unwrap();
    builder.append_store(block, live, original, None).unwrap();

    let selected = builder
        .append_project_index_at(block, live, zero, int, 8, true, None)
        .unwrap();
    let old = builder.append_load(block, selected, None).unwrap();
    let rhs = builder.append_load(block, rhs_input, None).unwrap();
    builder
        .append_store(block, live, replacement, None)
        .unwrap();
    let sum = builder
        .append_binary(
            block,
            int,
            old,
            rhs,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
        .unwrap();
    builder.append_store(block, selected, sum, None).unwrap();
    let values = [first, second].map(|place| builder.append_load(block, place, None).unwrap());
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: values.to_vec(),
            },
            None,
        )
        .unwrap();

    let (inputs, entry) = fixture.finish(builder.finish().unwrap());
    let mut machine = Machine::new().unwrap();
    let (activation, stop) = start(&mut machine, Rc::clone(&inputs), entry);
    let reply = answer(&mut machine, &inputs, &wait(stop), 5);
    assert_eq!(
        machine.advance(&activation, reply).unwrap(),
        ActivationStop::Returned
    );
    let result = activation.observe(&machine).unwrap().returned.unwrap();
    assert_eq!(
        [0, 1].map(|i| i64::from_le_bytes(result.bytes(i).unwrap().try_into().unwrap())),
        [22, 29]
    );
}

#[test]
fn reading_marker_backed_bytes_demands_the_binder_input() {
    use jai_semantic_model::test_fixtures::{AggregateFieldTestSetup, default_field};
    let mut fixture = InputFixture::new();
    let marker = fixture.fixture.primitive(PrimitiveType::Void);
    let integer = fixture.ty;
    let mut view = default_field(integer);
    view.layout.placement = jai_semantic_model::AggregateMemberPlacement::ResolvedSemantic {
        path: jai_semantic_model::AggregateMemberPath::direct(0),
        overlay: true,
    };
    let definition = fixture
        .fixture
        .aggregates
        .declare(jai_semantic_model::AggregateKey {
            kind: jai_semantic_model::AggregateKind::Struct,
            qualified_name: "Marker".into(),
            source_fingerprint: 93,
        });
    let aggregate = fixture.fixture.aggregates.get_mut(definition).unwrap();
    aggregate.source_complete = true;
    aggregate.publish_test_fields(vec![
        ("start".into(), default_field(marker), Vec::new()),
        ("value".into(), view, Vec::new()),
    ]);
    aggregate.set_associated_declarations(
        jai_semantic_model::MemberProductBuilder::<jai_semantic_model::AggregateDeclaration>::new()
            .finish(),
    );
    fixture.ty = fixture.fixture.types.intern(Type::Aggregate {
        definition,
        arguments: Vec::new(),
    });
    let (mut builder, block, root) = fixture.builder(vec![integer]);
    let field = builder
        .append_project_member(
            block,
            root,
            jai_jir::MemberProjection::new("value", integer, 0),
            None,
        )
        .unwrap();
    let value = builder.append_load(block, field, None).unwrap();
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    let (inputs, entry) = fixture.finish(builder.finish().unwrap());
    let mut machine = Machine::new().unwrap();
    let (activation, stop) = start(&mut machine, Rc::clone(&inputs), entry);
    let wait = wait(stop);
    let ty = wait.storage_type();
    let input =
        crate::machine::ProducedValueInput::Value(crate::Value::Aggregate(crate::AggregateValue {
            ty,
            fields: BTreeMap::from([(
                crate::AggregateKey::Member("value".into()),
                crate::Value::Integer(42.into()),
            )]),
        }));
    let mut placement = crate::machine::ProducedValuePlacement::new(
        Arc::new(inputs.image().semantic.unwrap().clone()),
        ty,
        input,
    )
    .unwrap();
    let projection = placement.advance(&mut machine).unwrap();
    let bytes =
        ExecutionArgument::returned(crate::machine::MachineValue::from_projection(projection));
    let reply = request(&inputs, BinderInputReply::new(&wait, wait.key(), bytes));
    assert_eq!(
        machine.advance(&activation, reply).unwrap(),
        ActivationStop::Returned
    );
    assert_eq!(returned_i64(&machine, &activation), 42);
}

#[test]
fn temporary_survives_binder_retry_and_expires_on_release_fault_or_cancellation() {
    let mut fixture = InputFixture::new();
    let pointer = fixture.fixture.stores.types.intern(Type::Pointer {
        pointee: fixture.ty,
        typed: true,
    });
    let (mut builder, block, place) = fixture.builder(vec![fixture.ty]);
    let one = fixture.integer(&mut builder, block, 1);
    let outer = builder
        .append_acquire_temporary(block, pointer, one, None)
        .unwrap();
    let element = builder
        .append_project_dereference(block, outer, fixture.ty, 8, None)
        .unwrap();
    let value = fixture.integer(&mut builder, block, 37);
    builder.append_store(block, element, value, None).unwrap();
    // The binder is not the last stack allocation during this read or its retry.
    let count = builder.append_load(block, place, None).unwrap();
    let inner = builder
        .append_acquire_temporary(block, pointer, count, None)
        .unwrap();
    builder
        .append_release_temporary(block, inner, None)
        .unwrap();
    let loaded = builder.append_load(block, element, None).unwrap();
    builder
        .append_release_temporary(block, outer, None)
        .unwrap();
    let again = builder.append_load(block, place, None).unwrap();
    let result = builder
        .append_binary(
            block,
            fixture.ty,
            loaded,
            again,
            BinaryOp::Add,
            OverflowMode::Checked,
            None,
        )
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
    let (inputs, entry) = fixture.finish(builder.finish().unwrap());
    use crate::machine::Registers;
    use crate::machine::decode::Op;
    for fast in [false, true] {
        let mut machine = Machine::new().unwrap();
        let id = machine.function_id(&inputs, &entry).unwrap();
        let code = machine.load(&mut Registers::default(), id).unwrap();
        if fast {
            let compiled = code
                .compiled_bytecode()
                .expect("ordinary scalar operations should compile");
            let mut temporary_ops = 0;
            for (pc, op) in code.ops.iter().enumerate() {
                if matches!(
                    op,
                    Op::AcquireTemporary { .. } | Op::ReleaseTemporary { .. }
                ) {
                    assert!(
                        !compiled.starts_at(pc as u32),
                        "scoped temporary must fall back"
                    );
                    temporary_ops += 1;
                }
            }
            assert_eq!(temporary_ops, 4);
        } else {
            assert!(code.bytecode.set(None).is_ok());
        }
        for reply in [Some(5), Some(-1), None] {
            let (activation, stop) = start(&mut machine, Rc::clone(&inputs), entry.clone());
            let wait = wait(stop);
            let temporary = {
                let state = machine.activation(&activation).unwrap();
                let core = state.run.as_ref().unwrap().core();
                core.stack.as_ref().unwrap().frame_reference()
            };
            assert_eq!(
                machine
                    .memory
                    .read_reference(&temporary, 8)
                    .unwrap()
                    .initialized_bytes(0..8)
                    .unwrap(),
                &37_i64.to_le_bytes()
            );
            if let Some(count) = reply {
                let request = answer(&mut machine, &inputs, &wait, count);
                let stop = machine.advance(&activation, request).unwrap();
                if count < 0 {
                    assert_eq!(stop, ActivationStop::Failed);
                    assert_eq!(
                        activation.observe(&machine).unwrap().fault.unwrap().message,
                        "invalid compile-time temporary extent"
                    );
                } else {
                    assert_eq!(stop, ActivationStop::Returned);
                    assert_eq!(returned_i64(&machine, &activation), 42);
                }
            } else {
                machine.retire(&activation).unwrap();
            }
            assert!(machine.memory.read_reference(&temporary, 8).is_err());
        }
    }
}
