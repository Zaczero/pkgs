//! A C callback joins its actual pending global initializer without replaying C.

use super::*;

#[test]
fn callback_global_read_joins_its_original_ticket_and_resumes_the_same_c_call() {
    assert_callback_global_wait(GlobalCallbackResult::Read);
}

#[test]
fn callback_global_address_waits_at_native_return_without_replaying_its_body() {
    assert_callback_global_wait(GlobalCallbackResult::Address);
}

#[derive(Clone, Copy)]
enum GlobalCallbackResult {
    Read,
    Address,
}

fn assert_callback_global_wait(result: GlobalCallbackResult) {
    let root = jai_test_support::TestRoot::new("callback-global-query");
    let execution = Rc::new(crate::CompilationExecution::default());
    let mut machine = Machine::with_compilation_execution(
        jai_module_libraries::ProviderInputs::external_only(),
        Rc::clone(&execution),
    )
    .unwrap();
    let mut fixture = Fixture::new();
    let integer = fixture.primitive(PrimitiveType::S64);
    let constant = fixture.integer(79);
    let one = fixture.integer(1);
    let pointer = fixture.types.intern(Type::Pointer {
        pointee: integer,
        typed: true,
    });
    let global = GlobalKey::new(jai_base::UnitId(1930), GlobalDeclarationId(1));
    let counter = GlobalKey::new(jai_base::UnitId(1930), GlobalDeclarationId(2));
    let completed = GlobalKey::new(jai_base::UnitId(1930), GlobalDeclarationId(3));
    let group =
        super::super::super::GlobalInitializerGroup::new(jai_engine::SemanticWorkId::fresh());
    let ticket = group.ticket(0);
    let mut shape = signature(Vec::new(), vec![match result {
        GlobalCallbackResult::Read => integer,
        GlobalCallbackResult::Address => pointer,
    }]);
    shape.calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
    let mut builder = FunctionBuilder::new(SignatureId(1931), shape);
    builder.set_runtime(false);
    let block = builder.create_block();
    let counter_place = builder.add_global_place(integer, 8, counter.clone(), "callback_entries");
    let previous = builder.append_load(block, counter_place, None).unwrap();
    let one = builder.append_constant(block, integer, one, None).unwrap();
    let next = builder
        .append_binary(
            block,
            integer,
            previous,
            one,
            jai_jir::BinaryOp::Add,
            jai_jir::OverflowMode::Wrapping,
            None,
        )
        .unwrap();
    builder
        .append_store(block, counter_place, next, None)
        .unwrap();
    let place = builder.add_global_place(integer, 8, global.clone(), "pending_callback_global");
    let value = match result {
        GlobalCallbackResult::Read => builder.append_load(block, place, None).unwrap(),
        GlobalCallbackResult::Address => builder
            .append_address_of(block, pointer, place, None)
            .unwrap(),
    };
    let completed_place =
        builder.add_global_place(integer, 8, completed.clone(), "callback_body_completed");
    builder
        .append_store(block, completed_place, one, None)
        .unwrap();
    builder
        .set_terminator(
            block,
            Terminator::Return {
                values: vec![value],
            },
            None,
        )
        .unwrap();
    let callback_key = key(1931);
    let source_identity = super::super::super::ActivationIdentity::fresh();
    let mut callbacks = Bodies {
        activation_identity: Some(source_identity),
        ..Default::default()
    };
    callbacks
        .globals
        .borrow_mut()
        .insert(global.clone(), Global {
            ty: integer,
            symbol: Some("pending_callback_global".into()),
            initialization: super::super::super::GlobalInitialization::Pending(ticket.clone()),
        });
    callbacks
        .globals
        .borrow_mut()
        .insert(counter.clone(), Global {
            ty: integer,
            symbol: Some("callback_entries".into()),
            initialization: super::super::super::GlobalInitialization::Ready(None),
        });
    callbacks
        .globals
        .borrow_mut()
        .insert(completed.clone(), Global {
            ty: integer,
            symbol: Some("callback_body_completed".into()),
            initialization: super::super::super::GlobalInitialization::Ready(None),
        });
    callbacks
        .functions
        .insert(callback_key.clone(), builder.finish().unwrap());
    let inputs = callbacks.execution_inputs(&fixture.image());
    let product = inputs.executable_product(&callback_key);
    machine
        .bind_execution_services(product.service_owner().unwrap(), inputs.as_ref())
        .unwrap();
    let callback = machine
        .procedure_address(&inputs, &callback_key, "read_pending_global")
        .unwrap();
    let read = match result {
        GlobalCallbackResult::Read => {
            format!("((int64_t (*)(void))(uintptr_t){callback}ULL)()")
        },
        GlobalCallbackResult::Address => {
            format!("*((int64_t *(*)(void))(uintptr_t){callback}ULL)()")
        },
    };
    let library = super::super::cold_load::compile_shared(
        &root,
        "global_query",
        &format!(
            r#"
#include <stdint.h>
static int64_t calls;
EXPORT int64_t invoke_pending_global(void) {{
    calls += 1;
    int64_t value = {read};
    return calls * 100 + value;
}}
"#
        ),
        false,
    );
    let binding =
        super::super::cold_load::foreign_binding(&library, "invoke_pending_global", integer, 1932);
    let mut caller = Bodies {
        activation_identity: Some(super::super::super::ActivationIdentity::fresh()),
        ..Default::default()
    };
    caller.functions.insert(
        key(1932),
        super::super::cold_load::foreign_call_body(
            1932,
            signature(Vec::new(), vec![integer]),
            integer,
            binding,
        ),
    );
    let caller_inputs = caller.execution_inputs(&fixture.image());
    let caller_product = caller_inputs.executable_product(&key(1932));
    machine
        .bind_execution_services(
            caller_product.service_owner().unwrap(),
            caller_inputs.as_ref(),
        )
        .unwrap();
    let native = prepare_native(&mut machine, &execution, caller_inputs, key(1932));
    let image = Arc::new(
        jai_jir::FrozenSemanticImage::from_functions_with_roots(
            fixture.stores.finish(),
            fixture.target,
            jai_semantic_model::MetadataOwnerId(1),
            std::iter::empty(),
            std::iter::empty(),
            jai_jir::FrozenSemanticRoots::new(
                [integer],
                [constant],
                std::iter::empty(),
                std::iter::empty(),
            ),
            std::iter::empty::<&jai_jir::Function>(),
        )
        .unwrap(),
    );
    let started = native.start(Vec::new()).unwrap();
    let mut waits = 0;
    loop {
        match execution
            .services()
            .next()
            .expect("the native continuation remains owned")
        {
            crate::ExecutionProgress::Query(demand) => {
                if let Some(wait) = demand.input().global_input() {
                    waits += 1;
                    assert_eq!(waits, 1);
                    assert_eq!(wait.key(), &global);
                    assert!(wait.ticket().same_issuer(&ticket));
                    assert!(wait.ticket().outcome().is_none());
                    assert_eq!(demand.input().owner().unwrap(), source_identity);
                    assert_eq!(
                        demand.input().entered_execution().unwrap().activation,
                        native.identity()
                    );
                    assert!(native.is_service_parked());
                    if matches!(result, GlobalCallbackResult::Address) {
                        assert_eq!(
                            machine.global_bytes(completed.clone()).unwrap(),
                            1_i64.to_le_bytes(),
                            "the body returned its address before native-result readiness waits",
                        );
                    }
                    assert!(
                        group.publish(
                            vec![Some(
                                super::super::super::GlobalInitializerValue::Constant {
                                    constant,
                                    ty: integer,
                                    image: Arc::clone(&image),
                                },
                            )]
                            .into_boxed_slice()
                        )
                    );
                }
                assert!(
                    demand
                        .serve(|input| machine.serve_execution_query(input))
                        .is_ok()
                );
            },
            crate::ExecutionProgress::Reply(reply) => assert!(reply.try_deliver().is_ok()),
            crate::ExecutionProgress::NativeReady(owner) => {
                assert_eq!(owner.activation, native.identity());
                break;
            },
            crate::ExecutionProgress::Compiler(_) => {
                panic!("this callback issued no Compiler request")
            },
            crate::ExecutionProgress::CompilationService(_) => {
                panic!("same-world reentry retains its native ancestor")
            },
        }
    }
    let observed = started.wait().unwrap().unwrap();
    assert_eq!(
        observed.stop,
        Some(super::super::super::ActivationStop::Returned)
    );
    assert_eq!(waits, 1);
    assert_eq!(
        machine.global_bytes(counter).unwrap(),
        1_i64.to_le_bytes(),
        "the original callback body must execute once across its input wait",
    );
    assert_eq!(
        i64::from_le_bytes(
            observed
                .returned
                .unwrap()
                .bytes(0)
                .unwrap()
                .try_into()
                .unwrap()
        ),
        179,
        "C must execute once around the original callback/global continuation",
    );
    assert!(matches!(
        native.retire().unwrap().wait().unwrap(),
        Err(super::super::super::RetirementRefusal::Terminal)
    ));
    drop(native);
    execution.finish_callbacks();
    close_test_machine(machine);
}
