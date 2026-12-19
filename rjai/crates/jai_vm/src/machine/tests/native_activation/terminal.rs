//! Native cancellation must reacquire guest access before returning through C.

use std::io::{Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;

use super::*;

struct ReleaseNative(UnixStream);

impl Drop for ReleaseNative {
    fn drop(&mut self) {
        // Unblock the C fixture on assertion failure as well as normal cleanup.
        // A closed peer no longer needs releasing; do not panic in cleanup.
        drop(self.0.write_all(b"R"));
    }
}

#[test]
fn cancelled_service_receiver_drains_after_the_other_native_segment_and_preserves_its_service() {
    let (mut entered, entered_native) = UnixStream::pair().unwrap();
    let (release, release_native) = UnixStream::pair().unwrap();
    let (mut finished, finished_native) = UnixStream::pair().unwrap();
    let execution = Rc::new(crate::CompilationExecution::default());
    let mut machine = Machine::with_compilation_execution(
        jai_module_libraries::ProviderInputs::external_only(),
        Rc::clone(&execution),
    )
    .unwrap();
    let mut fixture = Fixture::new();
    let integer = fixture.primitive(PrimitiveType::S64);
    let callback_key = key(1921);
    let mut shape = signature(Vec::new(), vec![integer]);
    shape.calling_convention = jai_semantic_model::ExecutableCallingConvention::C;
    shape.compile_time_only = true;
    let mut builder = FunctionBuilder::new(SignatureId(1921), shape);
    builder.set_runtime(false);
    let entry = builder.create_block();
    let result = builder
        .append_compile_time_value(
            entry,
            integer,
            jai_jir::CompileTimeOp::CompilerCurrentWorkspace,
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![result],
            },
            None,
        )
        .unwrap();
    let source_identity = super::super::super::ActivationIdentity::fresh();
    let mut callbacks = Bodies {
        activation_identity: Some(source_identity),
        ..Default::default()
    };
    callbacks
        .functions
        .insert(callback_key.clone(), builder.finish().unwrap());
    let callback_inputs = callbacks.execution_inputs(&fixture.image());
    let callback_product = callback_inputs.executable_product(&callback_key);
    machine
        .bind_execution_services(
            callback_product.service_owner().unwrap(),
            callback_inputs.as_ref(),
        )
        .unwrap();
    let callback = machine
        .procedure_address(&callback_inputs, &callback_key, "terminal_service")
        .unwrap();
    let root = jai_test_support::TestRoot::new("native-terminal-resume");
    let library = super::super::cold_load::compile_shared(
        &root,
        "terminal",
        &format!(
            r#"
#include <stdint.h>
#include <stdatomic.h>
#include <unistd.h>
static _Atomic int p_returned;
static _Atomic int q_released;
static int64_t service(void) {{
    return ((int64_t (*)(void))(uintptr_t){callback}ULL)();
}}
uint64_t terminal_p(void) {{
    service();
    atomic_store(&p_returned, 1);
    char tag = atomic_load(&q_released) ? 'P' : 'X';
    (void)write({finished_fd}, &tag, 1);
    return 5;
}}
uint64_t terminal_q(void) {{
    (void)write({entered_fd}, "Q", 1);
    char release;
    if (read({release_fd}, &release, 1) != 1) return 991;
    if (atomic_load(&p_returned)) return 992;
    atomic_store(&q_released, 1);
    return (uint64_t)service();
}}
"#,
            finished_fd = finished_native.as_raw_fd(),
            entered_fd = entered_native.as_raw_fd(),
            release_fd = release_native.as_raw_fd(),
        ),
        false,
    );
    let mut roots = Vec::new();
    for (slot, name) in [(1922, "terminal_p"), (1923, "terminal_q")] {
        let binding = super::super::cold_load::foreign_binding(&library, name, integer, slot);
        let mut bodies = Bodies {
            activation_identity: Some(super::super::super::ActivationIdentity::fresh()),
            ..Default::default()
        };
        bodies.functions.insert(
            key(slot),
            super::super::cold_load::foreign_call_body(
                slot,
                signature(Vec::new(), vec![integer]),
                integer,
                binding,
            ),
        );
        let inputs = bodies.execution_inputs(&fixture.image());
        let product = inputs.executable_product(&key(slot));
        machine
            .bind_execution_services(product.service_owner().unwrap(), inputs.as_ref())
            .unwrap();
        roots.push(prepare_native(&mut machine, &execution, inputs, key(slot)));
    }
    let _release_on_failure = ReleaseNative(release.try_clone().unwrap());
    let started_p = roots[0].start(Vec::new()).unwrap();
    let services = execution.services();
    let p = crate::ExecutionProgressOwner {
        workspace: None,
        activation: roots[0].identity(),
    };
    let q = crate::ExecutionProgressOwner {
        workspace: None,
        activation: roots[1].identity(),
    };
    let demand_p = loop {
        match services.next_for(&[p]).expect("P's actual native service") {
            crate::ExecutionProgress::Compiler(demand) => break demand,
            crate::ExecutionProgress::Query(demand) => {
                assert!(
                    demand
                        .serve(|input| machine.serve_execution_query(input))
                        .is_ok()
                );
            },
            crate::ExecutionProgress::Reply(reply) => assert!(reply.try_deliver().is_ok()),
            crate::ExecutionProgress::NativeReady(_) => panic!("P returned before its service"),
            crate::ExecutionProgress::CompilationService(_) => {
                panic!("P admitted no independent callback")
            },
        }
    };
    assert_eq!(demand_p.input().entered_execution(), Some(p));
    assert_eq!(demand_p.input().owner().unwrap(), source_identity);
    let started_q = roots[1].start(Vec::new()).unwrap();
    // Q must obtain its decoded entry body from the source owner before it can
    // enter C and signal. Do not block the source owner on that later signal.
    let Some(crate::ExecutionProgress::Query(demand)) = services.next_for(&[q]) else {
        panic!("Q did not request its entry body");
    };
    assert!(
        demand
            .serve(|input| machine.serve_execution_query(input))
            .is_ok()
    );
    let Some(crate::ExecutionProgress::Reply(reply)) = services.next_for(&[q]) else {
        panic!("Q did not retain its entry body reply");
    };
    assert!(reply.try_deliver().is_ok());
    let mut signal = [0];
    entered
        .set_read_timeout(Some(std::time::Duration::from_secs(15)))
        .unwrap();
    entered.read_exact(&mut signal).unwrap();
    assert_eq!(signal, *b"Q");
    assert!(!execution.guest_segment_available());
    let retained = services.cancel_activation(p);
    drop(demand_p);
    // Observe that P has received the disconnect and is waiting on actual
    // execution access, rather than relying on a scheduling delay.
    execution.guest_segments().wait_for_terminal_waiter();
    (&release).write_all(b"R").unwrap();
    loop {
        match services
            .next_for(&[q])
            .expect("Q's independent service remains admitted")
        {
            crate::ExecutionProgress::Compiler(demand) => {
                assert_eq!(demand.input().entered_execution(), Some(q));
                assert_eq!(demand.input().owner().unwrap(), source_identity);
                assert!(
                    demand
                        .complete(Ok(super::super::super::WorkspaceReply::PublicWorkspace(73)))
                        .is_ok()
                );
            },
            crate::ExecutionProgress::Query(demand) => {
                assert!(
                    demand
                        .serve(|input| machine.serve_execution_query(input))
                        .is_ok()
                );
            },
            crate::ExecutionProgress::Reply(reply) => assert!(reply.try_deliver().is_ok()),
            crate::ExecutionProgress::NativeReady(_) => break,
            crate::ExecutionProgress::CompilationService(_) => {
                panic!("Q admitted no independent callback")
            },
        }
    }
    let stopped_q = started_q.wait().unwrap().unwrap();
    assert_eq!(
        stopped_q.stop,
        Some(super::super::super::ActivationStop::Returned)
    );
    assert_eq!(
        stopped_q.returned.unwrap().bytes(0).unwrap(),
        &73_i64.to_le_bytes()
    );
    let stopped_p = started_p.wait().unwrap().unwrap();
    assert_eq!(
        stopped_p.stop,
        Some(super::super::super::ActivationStop::Failed)
    );
    finished.read_exact(&mut signal).unwrap();
    assert_eq!(
        signal, *b"P",
        "P returned through C before Q released its segment"
    );
    drop(retained);
    execution.finish_callbacks();
}
