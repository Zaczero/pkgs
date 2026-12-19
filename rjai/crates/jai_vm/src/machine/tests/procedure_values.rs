use jai_semantic_model::{CallingConvention, ExecutableCallingConvention, ReferenceValueKey};

use super::*;

/// Send a checked identity function between separately frozen products and
/// invoke it as (parameter) -> result. All three types are pointer-sized.
fn invoke_across_images(
    source: Fixture,
    actual: TypeId,
    mut caller: Fixture,
    parameter: TypeId,
    result: TypeId,
    convention: ExecutableCallingConvention,
) -> Result<(), crate::machine::Fault> {
    use jai_semantic_model::{MetadataOwnerId, ProcedureParameter, ProcedureParameterPolicy};

    use crate::machine::constants::ConstantInputs;
    use crate::machine::{ExecutionArgument, Outcome, ReferenceInterpretation};

    let freeze = |fixture: Fixture, function: Function, slot| {
        let body = ExecutableBodyKey::from(jai_jir::ExecutableBodyIdentity {
            universe: fixture.stores.universe_id(),
            ..key(slot).identity().clone()
        });
        let image = jai_jir::FrozenSemanticImage::from_functions(
            fixture.stores.finish(),
            fixture.target,
            MetadataOwnerId(1),
            [],
            [],
            [&function],
        )
        .unwrap();
        let mut program = Bodies::default();
        program.functions.insert(body.clone(), function);
        (body, program.execution_inputs(&Image::from_frozen(&image)))
    };
    let mut identity = FunctionBuilder::new(SignatureId(1), ExecutableSignature {
        calling_convention: convention,
        ..signature(vec![actual], vec![actual])
    });
    let block = identity.create_block();
    let value = identity
        .add_block_parameter(block, actual, jai_jir::ValueClass::Runtime)
        .unwrap();
    identity
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    let (function, source) = freeze(source, identity.finish().unwrap(), 101);

    let procedure = caller.types.intern(Type::Procedure {
        parameters: vec![ProcedureParameter {
            name: None,
            ty: parameter,
            default_source: None,
            using: false,
            policy: ProcedureParameterPolicy::Runtime,
        }],
        returns: vec![result],
        return_names: vec![None],
        directives: Default::default(),
        must_returns: vec![false],
        generic_parameters: Vec::new(),
        calling_convention: match convention {
            ExecutableCallingConvention::Jai => CallingConvention::Jai,
            ExecutableCallingConvention::C => CallingConvention::C,
            ExecutableCallingConvention::CxxNonPod => unreachable!("pointer callback fixture"),
        },
        context: false,
        variadic_parameter: None,
        specialization_key: Vec::new(),
    });
    let mut invoke = FunctionBuilder::new(
        SignatureId(2),
        signature(vec![procedure, parameter], vec![result]),
    );
    invoke.register_signature(SignatureId(3), ExecutableSignature {
        calling_convention: convention,
        ..signature(vec![parameter], vec![result])
    });
    let block = invoke.create_block();
    let value = invoke
        .add_block_parameter(block, procedure, jai_jir::ValueClass::Runtime)
        .unwrap();
    let arg = invoke
        .add_block_parameter(block, parameter, jai_jir::ValueClass::Runtime)
        .unwrap();
    let values = invoke
        .append_call(
            block,
            Callee::Indirect {
                value,
                signature: SignatureId(3),
            },
            vec![arg],
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    invoke
        .set_terminator(block, Terminator::Return { values }, None)
        .unwrap();
    let (entry, caller) = freeze(caller, invoke.finish().unwrap(), 102);

    let mut machine = Machine::new().unwrap();
    let (address, reference) = machine
        .constant_procedure_value(ConstantInputs::Local(&source), &function, "identity", None)
        .unwrap();
    let callback = ExecutionArgument::encoded(
        Representation::from_reference(
            address.to_le_bytes(),
            ReferenceInterpretation::Procedure(reference),
        ),
        &machine,
    );
    let argument = ExecutionArgument::scalar(&[0; 8]).unwrap();
    let Outcome::Returned(returned) = machine.run(
        caller,
        &entry,
        &[callback, argument],
        None,
        jai_engine::RuntimeCheckMode::NONFATAL,
    )?
    else {
        panic!("expected a callback result");
    };
    assert_eq!(returned.bytes(0).unwrap(), [0; 8]);
    Ok(())
}

fn pointer(fixture: &mut Fixture, element: PrimitiveType) -> TypeId {
    let pointee = fixture.primitive(element);
    fixture.types.intern(Type::Pointer {
        pointee,
        typed: element != PrimitiveType::Void,
    })
}

#[test]
fn c_call_vm_body_requires_exact_parameter_even_after_pointer_erasure() {
    for element in [PrimitiveType::U8, PrimitiveType::Void, PrimitiveType::U32] {
        let mut source = Fixture::new();
        let mut caller = Fixture::new();
        let actual = pointer(&mut source, PrimitiveType::U8);
        let parameter = pointer(&mut caller, element);
        let result = pointer(&mut caller, PrimitiveType::U8);
        let call = invoke_across_images(
            source,
            actual,
            caller,
            parameter,
            result,
            ExecutableCallingConvention::C,
        );
        if element == PrimitiveType::U8 {
            call.unwrap();
        } else {
            let fault = call.unwrap_err();
            assert!(fault.message.contains("signature differs"), "{fault}");
        }
    }
}

#[test]
fn forked_stores_match_permuted_callback_types() {
    let mut source = Fixture::new();
    let mut caller = Fixture {
        stores: source.stores.snapshot().builder(),
        target: source.target,
    };
    assert_ne!(source.stores.owner_id(), caller.stores.owner_id());
    assert_eq!(source.stores.universe_id(), caller.stores.universe_id());
    let actual = pointer(&mut source, PrimitiveType::U8);
    pointer(&mut caller, PrimitiveType::U32);
    let expected = pointer(&mut caller, PrimitiveType::U8);
    assert_ne!(actual, expected);
    invoke_across_images(
        source,
        actual,
        caller,
        expected,
        expected,
        ExecutableCallingConvention::Jai,
    )
    .unwrap();
}

#[test]
fn forked_stores_do_not_share_numeric_callback_type_ids() {
    let mut source = Fixture::new();
    let mut caller = Fixture {
        stores: source.stores.snapshot().builder(),
        target: source.target,
    };
    let actual = pointer(&mut source, PrimitiveType::U8);
    let expected = pointer(&mut caller, PrimitiveType::U32);
    assert_eq!(actual, expected);
    let fault = invoke_across_images(
        source,
        actual,
        caller,
        expected,
        expected,
        ExecutableCallingConvention::Jai,
    )
    .unwrap_err();
    assert!(fault.message.contains("signature differs"), "{fault}");
}

#[test]
fn cross_universe_calls_keep_pointer_erasure_parameter_only() {
    for erased_result in [false, true] {
        let mut source = Fixture::new();
        let mut caller = Fixture::new();
        let actual = pointer(&mut source, PrimitiveType::U8);
        let erased = pointer(&mut caller, PrimitiveType::Void);
        let result = if erased_result {
            erased
        } else {
            pointer(&mut caller, PrimitiveType::U8)
        };
        let call = invoke_across_images(
            source,
            actual,
            caller,
            erased,
            result,
            ExecutableCallingConvention::Jai,
        );
        if erased_result {
            assert!(call.unwrap_err().message.contains("signature differs"));
        } else {
            call.unwrap();
        }
    }
}

#[test]
fn independently_issued_private_nominals_do_not_match() {
    let private = |fixture: &mut Fixture| {
        let underlying = fixture.primitive(PrimitiveType::U8);
        let pointee = fixture.types.intern(Type::Distinct {
            name: "ID".into(),
            nominal_identity: jai_semantic_model::NominalDefinitionIdentity::fresh_private(),
            underlying,
            variant_flags: 0,
        });
        fixture.types.intern(Type::Pointer {
            pointee,
            typed: true,
        })
    };
    let mut source = Fixture::new();
    let mut caller = Fixture {
        stores: source.stores.snapshot().builder(),
        target: source.target,
    };
    let actual = private(&mut source);
    let expected = private(&mut caller);
    assert_eq!(actual, expected);
    let fault = invoke_across_images(
        source,
        actual,
        caller,
        expected,
        expected,
        ExecutableCallingConvention::Jai,
    )
    .unwrap_err();
    assert!(fault.message.contains("signature differs"), "{fault}");
}

#[test]
fn canonical_jai_cells_keep_each_original_program_for_indirect_dispatch() {
    let mut fixture = Fixture::new();
    let (first, second) =
        procedure_programs(&mut fixture, ExecutableCallingConvention::Jai, [31, 79]);
    let image = fixture.image();
    let first_inputs = first.execution_inputs(&image);
    let second_inputs = second.execution_inputs(&image);
    let mut machine = Machine::new().unwrap();
    let first_value = returned_procedure(&mut machine, Rc::clone(&first_inputs));
    let second_value = returned_procedure(&mut machine, Rc::clone(&second_inputs));
    assert_eq!(address(&first_value), address(&second_value));
    // Both programs issued this cell. A typed native argument alone cannot
    // choose between them, unlike either original VM value below.
    let callback_type = first.functions[&key(88)].signatures[&SignatureId(3)].parameters[0];
    let imported = super::super::foreign_values::import_value(
        &machine,
        &image,
        callback_type,
        &address(&first_value).to_ne_bytes(),
    )
    .unwrap();
    assert!(matches!(
        imported.representation().reference(0..8).unwrap(),
        jai_memory::ReferenceObservation::Complete(
            super::super::ReferenceInterpretation::NativePointer
        )
    ));
    assert_eq!(value_key(&first_value), value_key(&second_value));
    assert!(matches!(
        value_key(&first_value),
        ReferenceValueKey::Procedure(_)
    ));
    assert_ne!(
        address(&first_value),
        machine
            .procedure_address(&first_inputs, &key(90), "leaf")
            .unwrap(),
    );

    for (value, expected) in [(first_value, 31), (second_value, 79)] {
        let argument = super::super::ExecutionArgument::returned(
            super::super::MachineValue::new(value, 0).unwrap(),
        );
        let outcome = machine
            .run(
                Rc::clone(&first_inputs),
                &key(88),
                &[argument],
                None,
                jai_engine::RuntimeCheckMode::NONFATAL,
            )
            .unwrap();
        let super::super::Outcome::Returned(returned) = outcome else {
            panic!("indirect call must return");
        };
        assert_eq!(
            i64::from_le_bytes(returned.bytes(0).unwrap().try_into().unwrap()),
            expected
        );
    }
}

#[test]
fn native_callbacks_keep_original_programs_and_stable_entry_capabilities() {
    let mut fixture = Fixture::new();
    let (first, second) =
        procedure_programs(&mut fixture, ExecutableCallingConvention::C, [43, 97]);
    let image = fixture.image();
    let first_inputs = first.execution_inputs(&image);
    let second_inputs = second.execution_inputs(&image);
    let mut machine = Machine::new().unwrap();
    let first_value = returned_procedure(&mut machine, Rc::clone(&first_inputs));
    let first_alias = returned_procedure(&mut machine, first.execution_inputs(&image));
    let second_value = returned_procedure(&mut machine, second_inputs);
    assert_eq!(address(&first_value), address(&first_alias));
    assert_eq!(value_key(&first_value), value_key(&first_alias));
    assert_ne!(address(&first_value), address(&second_value));
    let ReferenceValueKey::NativeCallback {
        entry: first_entry,
        callable: first_callable,
    } = value_key(&first_value)
    else {
        panic!("first value must retain its native callback capability");
    };
    let ReferenceValueKey::NativeCallback {
        entry: second_entry,
        callable: second_callable,
    } = value_key(&second_value)
    else {
        panic!("second value must retain its native callback capability");
    };
    assert_eq!(first_callable, second_callable);
    assert_ne!(first_entry, second_entry);

    // SAFETY: these retained native entries have contextless C () -> s64 signatures.
    let callbacks: [unsafe extern "C" fn() -> i64; 2] = unsafe {
        [
            std::mem::transmute::<u64, unsafe extern "C" fn() -> i64>(address(&first_value)),
            std::mem::transmute::<u64, unsafe extern "C" fn() -> i64>(address(&second_value)),
        ]
    };
    let returned = machine
        .call_native_function(None, jai_engine::RuntimeCheckMode::NONFATAL, &[], || {
            // SAFETY: both retained entries have the C signature above and
            // remain live through this native publication.
            unsafe { [callbacks[0](), callbacks[1]()] }
        })
        .unwrap();
    assert!(
        returned.trap.is_none(),
        "both callbacks return without a trap"
    );
    assert!(returned.output.is_empty());
    assert_eq!(returned.value, [43, 97]);
}

fn address(value: &std::sync::Arc<super::super::RawReturn>) -> u64 {
    u64::from_le_bytes(value.bytes(0).unwrap().try_into().unwrap())
}

fn value_key(value: &std::sync::Arc<super::super::RawReturn>) -> ReferenceValueKey {
    let capture = value.projection(0).unwrap().capture_storage().unwrap();
    let [reference] = capture.snapshot().references() else {
        panic!("returned procedure must retain one exact reference");
    };
    let super::super::ReferenceInterpretation::Procedure(reference) = &reference.interpretation
    else {
        panic!("returned procedure must retain its original executable");
    };
    reference
        .value_key()
        .expect("source-owned procedure value identity")
}

fn returned_procedure(
    machine: &mut Machine,
    inputs: Rc<dyn super::super::ExecutionInputs>,
) -> std::sync::Arc<super::super::RawReturn> {
    let outcome = machine
        .run(
            inputs,
            &key(87),
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap();
    let super::super::Outcome::Returned(value) = outcome else {
        panic!("procedure producer must return");
    };
    std::sync::Arc::new(value)
}

fn procedure_programs(
    fixture: &mut Fixture,
    convention: ExecutableCallingConvention,
    values: [i64; 2],
) -> (Bodies, Bodies) {
    let s64 = fixture.primitive(PrimitiveType::S64);
    let procedure = fixture.types.intern(Type::Procedure {
        parameters: Vec::new(),
        returns: vec![s64],
        return_names: Vec::new(),
        directives: Default::default(),
        must_returns: Vec::new(),
        generic_parameters: Vec::new(),
        calling_convention: match convention {
            ExecutableCallingConvention::Jai => CallingConvention::Jai,
            ExecutableCallingConvention::C => CallingConvention::C,
            ExecutableCallingConvention::CxxNonPod => unreachable!("scalar callback fixture"),
        },
        context: false,
        variadic_parameter: None,
        specialization_key: Vec::new(),
    });
    let callback_signature = ExecutableSignature {
        calling_convention: convention,
        ..signature(Vec::new(), vec![s64])
    };
    let mut callback = FunctionBuilder::new(SignatureId(1), callback_signature.clone());
    let block = callback.create_block();
    let results = callback
        .append_call(
            block,
            Callee::Direct {
                symbol: "leaf".into(),
                signature: SignatureId(1),
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    let selected_call = InstId(callback.instruction_count() as u32 - 1);
    callback
        .set_terminator(block, Terminator::Return { values: results }, None)
        .unwrap();
    let callback = callback.finish().unwrap();

    let mut producer = FunctionBuilder::new(SignatureId(2), signature(Vec::new(), vec![procedure]));
    producer.register_signature(SignatureId(1), callback_signature.clone());
    let block = producer.create_block();
    let selected_reference = InstId(producer.instruction_count() as u32);
    let value = producer
        .append_function_ref(block, procedure, "callback", SignatureId(1), None, None)
        .unwrap();
    producer
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    let producer = producer.finish().unwrap();

    let mut invoke = FunctionBuilder::new(SignatureId(3), signature(vec![procedure], vec![s64]));
    invoke.register_signature(SignatureId(1), callback_signature.clone());
    let block = invoke.create_block();
    let value = invoke
        .add_block_parameter(block, procedure, jai_jir::ValueClass::Runtime)
        .unwrap();
    let results = invoke
        .append_call(
            block,
            Callee::Indirect {
                value,
                signature: SignatureId(1),
            },
            Vec::new(),
            None,
            jai_base::Inlining::Automatic,
        )
        .unwrap();
    invoke
        .set_terminator(block, Terminator::Return { values: results }, None)
        .unwrap();
    let invoke = invoke.finish().unwrap();

    let mut programs = Vec::new();
    for (slot, value) in [90, 91].into_iter().zip(values) {
        let constant = fixture.integer(value);
        let mut leaf = FunctionBuilder::new(SignatureId(1), callback_signature.clone());
        let block = leaf.create_block();
        let value = leaf.append_constant(block, s64, constant, None).unwrap();
        leaf.set_terminator(
            block,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
        let mut program = Bodies {
            incarnation: Some(jai_jir::JirProgramIncarnation::fresh()),
            ..Default::default()
        };
        program.functions.extend([
            (key(87), producer.clone()),
            (key(88), invoke.clone()),
            (key(89), callback.clone()),
            (key(slot), leaf.finish().unwrap()),
        ]);
        program.calls.extend([
            (
                (key(87), selected_reference),
                DirectCallTarget::Body(key(89)),
            ),
            ((key(89), selected_call), DirectCallTarget::Body(key(slot))),
        ]);
        programs.push(program);
    }
    let [first, second]: [Bodies; 2] = programs.try_into().ok().unwrap();
    (first, second)
}
