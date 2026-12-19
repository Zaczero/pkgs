use super::*;
use crate::{
    CompilerServiceDemand, CompilerServiceInput, CompilerServicePublisher, CompilerServices,
    ExecutionProgress, HostCompletion, PendingCompilerService,
};

fn next_demand(services: &CompilerServices) -> CompilerServiceDemand {
    match services.next().expect("a pending Compiler demand") {
        ExecutionProgress::Compiler(demand) => *demand,
        ExecutionProgress::NativeReady(_)
        | ExecutionProgress::CompilationService(_)
        | ExecutionProgress::Reply(_) => {
            panic!("no native activation is running")
        },
        ExecutionProgress::Query(_) => panic!("this fixture issued no executable query"),
    }
}

fn input(
    product: Arc<super::super::ExecutableInputProduct>,
    operation: u64,
) -> CompilerServiceInput {
    let request = super::super::WorkspaceRequest::new(
        super::super::WorkspaceRequestIdentity {
            workspace_store: Some(73),
            workspace: None,
            executable: product.incarnation(),
            source_owner: product.source_owner(),
            activation: super::super::ActivationIdentity::fresh(),
            operation,
            source_span: Some(jai_jir::SourceSpan {
                file: jai_base::FileId(9023),
                range: jai_base::TextRange::new(13, 29),
            }),
            source_origin: None,
            report_source: None,
        },
        super::super::WorkspaceOperation::ArgCount,
    );
    CompilerServiceInput {
        product,
        request,
        message_observation: None,
    }
}

fn route(
    services: &CompilerServices,
    input: &CompilerServiceInput,
) -> crate::ExecutionProgressRoute {
    services
        .register(crate::ExecutionProgressOwner {
            workspace: input.request.identity.workspace,
            activation: input.owner().unwrap(),
        })
        .unwrap()
}

fn product(owner: super::super::ActivationIdentity) -> Arc<super::super::ExecutableInputProduct> {
    let fixture = Fixture::new();
    let mut bodies = Bodies {
        activation_identity: Some(owner),
        ..Bodies::default()
    };
    bodies.functions.insert(key(1), host_effect_body());
    bodies
        .execution_inputs(&fixture.image())
        .executable_product(&key(1))
}

fn sharing_image(
    fixture: &Fixture,
    original: &dyn super::super::ExecutionInputs,
    bodies: Bodies,
) -> Rc<dyn super::super::ExecutionInputs> {
    let image = fixture.image();
    Rc::new(TestInputs {
        owner: image.owner,
        service_owner: bodies
            .compiler_service_owner()
            .map(|owner| Arc::new(super::super::ExecutionServiceOwner::new(owner))),
        bodies,
        executable: original.executable_image(),
        types: image.types.clone(),
        aggregates: image.aggregates.clone(),
        constants: image.constants.clone(),
        target: *image.target,
        type_infos: image
            .type_infos
            .map(|read| read.select_records(&mut read.iter().map(|info| info.id))),
        semantic: image.semantic.cloned(),
    })
}

fn waiter(
    publisher: CompilerServicePublisher,
    input: CompilerServiceInput,
    expected: u64,
) -> std::thread::JoinHandle<()> {
    std::thread::spawn(move || {
        std::thread_local! {
            static TLS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
        }
        TLS.set(expected + 100);
        let thread = std::thread::current().id();
        let local = std::pin::pin!(expected + 200);
        let address = std::ptr::from_ref(&*local);
        let original = input.request.clone();
        jai_ffi::set_errno(41);
        let wait = publisher.publish(input).unwrap();
        assert_eq!(jai_ffi::errno(), 41);
        assert!(original.reply_slot.same_slot(&wait.request().reply_slot));
        let reply = wait.wait().unwrap();
        assert_eq!(jai_ffi::errno(), 41);
        assert!(matches!(reply, super::super::WorkspaceReply::Count(value) if value == expected));
        assert_eq!(std::thread::current().id(), thread);
        assert_eq!(TLS.get(), expected + 100);
        assert_eq!(std::ptr::from_ref(&*local), address);
        assert_eq!(*local, expected + 200);
        assert!(matches!(
            original.retained_reply().unwrap(),
            Some(Ok(super::super::RetainedWorkspaceReply::Count(value))) if value == expected
        ));
    })
}

#[test]
fn executable_service_owner_survives_source_release_and_body_projection() {
    let fixture = Fixture::new();
    let owner = super::super::ActivationIdentity::fresh();
    let mut bodies = Bodies {
        activation_identity: Some(owner),
        ..Bodies::default()
    };
    bodies.functions.insert(key(1), host_effect_body());
    bodies.functions.insert(key(2), host_effect_body());
    let inputs = bodies.execution_inputs(&fixture.image());
    let source = Rc::downgrade(&inputs);
    let product = inputs.executable_product(&key(1));
    let projected = Arc::new(product.for_body(&key(2)));
    drop(inputs);
    assert!(source.upgrade().is_none());
    assert_eq!(projected.body(), &key(2));
    assert_eq!(product.identity(), projected.identity());
    assert_eq!(product.compiler_service_owner(), Some(owner));
    assert_eq!(projected.compiler_service_owner(), Some(owner));
    assert!(Program::activation_identity(projected.as_ref()).is_none());
    let original = input(product, 3);
    let projected = input(projected, 5);
    assert_eq!(original.owner().unwrap(), owner);
    assert_eq!(projected.owner().unwrap(), owner);
    assert_ne!(original.request.identity.activation, owner);
    assert_ne!(projected.request.identity.activation, owner);
    assert_ne!(
        original.request.identity.activation,
        projected.request.identity.activation
    );
}

#[test]
fn executable_source_domains_distinguish_templates_from_units_and_absent_provenance() {
    let original = product(super::super::ActivationIdentity::fresh());
    let issuer = jai_base::TemplateSourceOwnerIssuer;
    let physical = jai_base::UnitFingerprint::physical(
        "/__jai_vm_test__/template.jai",
        "debug",
        "linux-x86-64",
        "user",
    );
    let first = jai_base::SourceOwnerIdentity::Template(issuer.issue(physical));
    let second = jai_base::SourceOwnerIdentity::Template(issuer.issue(physical));
    let select = |source_owner| {
        Arc::new(super::super::ExecutableInputProduct::new(
            original.shared_image(),
            None,
            *original.target(),
            source_owner,
            original.body().clone(),
            None,
        ))
    };
    let first_product = select(Some(first));
    let second_product = select(Some(second));
    let unit_product = select(Some(jai_base::SourceOwnerIdentity::Instance(
        jai_base::UnitId(0),
    )));
    let standalone = select(None);
    let first_input = input(Arc::clone(&first_product), 1);
    assert_eq!(
        first_input.request.identity.host_identity().source_owner,
        Some(first)
    );
    assert_eq!(first_product.source_owner().unwrap().instance(), None);
    let first_key = super::super::ExecutionInputKey::of(first_product.as_ref());
    for other in [&second_product, &unit_product, &standalone] {
        assert!(
            first_key != super::super::ExecutionInputKey::of(other.as_ref()),
            "sharing an image does not erase a private template's source domain"
        );
    }
    let same_domain = select(Some(first));
    assert!(first_key == super::super::ExecutionInputKey::of(same_domain.as_ref()));
}

#[test]
fn shared_executable_image_keeps_each_producers_workspace_effects_with_its_owner() {
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let string = fixture.primitive(PrimitiveType::String);
    let name = fixture
        .constants
        .intern(ConstantValue::String(b"generated".to_vec()));
    let mut builder = FunctionBuilder::new(SignatureId(1), signature(Vec::new(), vec![s64]));
    builder.set_runtime(false);
    let entry = builder.create_block();
    let name = builder.append_constant(entry, string, name, None).unwrap();
    let workspace = builder
        .append_compile_time_value(
            entry,
            s64,
            jai_jir::CompileTimeOp::CompilerCreateWorkspace { name },
            None,
        )
        .unwrap();
    builder
        .set_terminator(
            entry,
            Terminator::Return {
                values: vec![workspace],
            },
            None,
        )
        .unwrap();
    let mut first_bodies = Bodies {
        activation_identity: Some(super::super::ActivationIdentity::fresh()),
        ..Bodies::default()
    };
    first_bodies
        .functions
        .insert(key(1), builder.finish().unwrap());
    let first = first_bodies.execution_inputs(&fixture.image());
    let second_bodies = Bodies {
        activation_identity: Some(super::super::ActivationIdentity::fresh()),
        workspaces: Rc::default(),
        ..first_bodies.clone()
    };
    let second = sharing_image(&fixture, first.as_ref(), second_bodies.clone());
    let first_product = first.executable_product(&key(1));
    let second_product = second.executable_product(&key(1));
    assert_eq!(first_product.identity(), second_product.identity());
    assert_ne!(
        first_product.compiler_service_owner(),
        second_product.compiler_service_owner()
    );
    let initial_first = first_bodies.workspaces.borrow().live_workspaces().len();
    let initial_second = second_bodies.workspaces.borrow().live_workspaces().len();
    let mut machine = Machine::new().unwrap();
    for inputs in [first, second] {
        assert!(matches!(
            machine.run(
                inputs,
                &key(1),
                &[],
                None,
                jai_engine::RuntimeCheckMode::NONFATAL
            ),
            Ok(super::super::Outcome::Returned(_))
        ));
    }
    assert_eq!(
        first_bodies.workspaces.borrow().live_workspaces().len(),
        initial_first + 1,
        "the first producer must not receive the second producer's workspace"
    );
    assert_eq!(
        second_bodies.workspaces.borrow().live_workspaces().len(),
        initial_second + 1
    );
}

#[test]
fn shared_image_start_refuses_another_service_owner_and_preserves_the_original_start() {
    let mut fixture = Fixture::new();
    let mut bodies = Bodies {
        activation_identity: Some(super::super::ActivationIdentity::fresh()),
        ..Bodies::default()
    };
    bodies
        .functions
        .insert(key(1), suspending_body(&mut fixture, 89, "original"));
    let first = bodies.execution_inputs(&fixture.image());
    let second = sharing_image(&fixture, first.as_ref(), Bodies {
        activation_identity: Some(super::super::ActivationIdentity::fresh()),
        ..bodies
    });
    let mut machine = Machine::new().unwrap();
    let input = start_input(first, key(1));
    let activation = machine.prepare_start(input.clone()).unwrap();
    let refused = machine
        .start(&activation, start_input(second, key(1)), &[])
        .unwrap_err();
    assert_eq!(*refused.reason, super::super::StartRefusal::WrongProgram);
    assert!(activation.observe(&machine).unwrap().stop.is_none());
    assert!(matches!(
        machine.start(&activation, input, &[]).unwrap(),
        super::super::ActivationStop::Dependency(wait) if wait.name == "original"
    ));
}

#[test]
fn shared_image_resume_refuses_another_service_owner_and_preserves_the_original_run() {
    let mut fixture = Fixture::new();
    let mut bodies = Bodies {
        activation_identity: Some(super::super::ActivationIdentity::fresh()),
        ..Bodies::default()
    };
    bodies
        .functions
        .insert(key(1), suspending_body(&mut fixture, 97, "original"));
    let first = bodies.execution_inputs(&fixture.image());
    let second = sharing_image(&fixture, first.as_ref(), Bodies {
        activation_identity: Some(super::super::ActivationIdentity::fresh()),
        ..bodies
    });
    let mut machine = Machine::new().unwrap();
    let run = match machine
        .run(
            Rc::clone(&first),
            &key(1),
            &[],
            None,
            jai_engine::RuntimeCheckMode::NONFATAL,
        )
        .unwrap()
    {
        super::super::Outcome::Suspended { dependency, run } => {
            assert_eq!(dependency, "original");
            run
        },
        _ => panic!("the first owner must suspend"),
    };
    let refused = match machine.resume(second.as_ref(), run, None) {
        Err(super::super::ResumeFailure::Refused(refused)) => refused,
        _ => panic!("a different service owner cannot resume the run"),
    };
    assert_eq!(*refused.reason, super::super::ResumeRefusal::WrongProgram);
    let returned = match machine.resume(first.as_ref(), *refused.input, None) {
        Ok(super::super::Outcome::Returned(returned)) => returned,
        _ => panic!("the original owner must remain resumable"),
    };
    assert_eq!(
        i64::from_le_bytes(returned.bytes(0).unwrap().try_into().unwrap()),
        97
    );
}

#[test]
fn nested_service_progress_preserves_each_native_waits_original_stack_and_reply() {
    let execution = crate::CompilationExecution::default();
    let services = execution.services();
    let owner = super::super::ActivationIdentity::fresh();
    let product = product(owner);
    let _route = route(services, &input(Arc::clone(&product), 7));
    let outer = waiter(services.publisher(), input(Arc::clone(&product), 7), 73);
    let demand = next_demand(services);
    assert_eq!(demand.input().owner().unwrap(), owner);
    assert_eq!(demand.input().request.identity.operation, 7);
    demand
        .serve(|outer_input| {
            assert!(outer_input.request.begin()?.is_none());
            let child = waiter(services.publisher(), input(Arc::clone(&product), 9), 83);
            let nested = next_demand(services);
            assert_eq!(nested.input().request.identity.operation, 9);
            nested
                .serve(|child_input| {
                    assert!(child_input.request.begin()?.is_none());
                    let reply = super::super::WorkspaceReply::Count(83);
                    child_input.request.finish(Ok(reply.clone()))?;
                    Ok(reply)
                })
                .unwrap();
            child.join().unwrap();
            let reply = super::super::WorkspaceReply::Count(73);
            outer_input.request.finish(Ok(reply.clone()))?;
            Ok(reply)
        })
        .unwrap();
    outer.join().unwrap();
    assert!(services.try_next().is_none());
}

#[test]
fn compiler_service_publication_refusal_retains_the_unperformed_exact_request() {
    let services = CompilerServices::default();
    let publisher = services.publisher();
    let input = input(product(super::super::ActivationIdentity::fresh()), 11);
    let original = input.request.clone();
    drop(services);
    let refused = match publisher.publish(input) {
        Ok(_) => panic!("the owning pump was destroyed"),
        Err(refused) => refused,
    };
    assert!(
        refused
            .input
            .request
            .reply_slot
            .same_slot(&original.reply_slot)
    );
    assert_eq!(refused.input.request.identity.operation, 11);
    assert_eq!(refused.reason.source_span(), original.identity.source_span);
    assert!(original.reply_slot.try_read().unwrap().is_none());
}

#[test]
fn unregistered_service_owner_is_refused_at_its_original_source() {
    let services = CompilerServices::default();
    let request = input(product(super::super::ActivationIdentity::fresh()), 12);
    let source = request.request.identity.source_span;
    let refused = match services.publisher().publish(request) {
        Ok(_) => panic!("an unowned producer cannot be admitted"),
        Err(refused) => refused,
    };
    assert_eq!(refused.reason.source_span(), source);
    assert!(refused.reason.message.contains("not retained"));
}

#[test]
fn retired_service_owner_refuses_late_work_and_wakes_its_pending_request() {
    let services = CompilerServices::default();
    let product = product(super::super::ActivationIdentity::fresh());
    let pending = input(Arc::clone(&product), 12);
    let route = route(&services, &pending);
    let wait = services.publisher().publish(pending).unwrap();
    drop(route);
    assert_eq!(
        wait.wait().unwrap_err().kind,
        super::super::FaultKind::CompilerServiceCancelled
    );
    let late = input(product, 13);
    let source = late.request.identity.source_span;
    let refusal = match services.publisher().publish(late) {
        Ok(_) => panic!("a retired producer cannot admit another demand"),
        Err(refusal) => refusal,
    };
    assert_eq!(refusal.reason.source_span(), source);
    assert!(refusal.reason.message.contains("not retained"));
    assert_eq!(services.close().len(), 1);
}

#[test]
fn waiting_for_a_retired_route_returns_without_an_event() {
    let services = CompilerServices::default();
    let owner = crate::ExecutionProgressOwner {
        workspace: None,
        activation: super::super::ActivationIdentity::fresh(),
    };
    let route = services.register(owner).unwrap();
    std::thread::scope(|scope| {
        let waiting = scope.spawn(|| services.next_for(&[owner]));
        drop(route);
        assert!(waiting.join().unwrap().is_none());
    });
}

#[test]
fn closed_compilation_terminal_receive_needs_no_parked_message() {
    let mut store = jai_engine::WorkspaceStore::new();
    let workspace = super::super::WorkspaceIdentity {
        store: store.identity(),
        handle: store.ensure_host().unwrap(),
    };
    let owner = crate::ExecutionProgressOwner {
        workspace: Some(workspace),
        activation: super::super::ActivationIdentity::fresh(),
    };
    let execution = crate::CompilationExecution::default();
    let services = execution.services();
    let _route = services.register(owner).unwrap();
    assert!(
        services
            .try_next_with_frontier(&[owner], &[owner])
            .is_none()
    );
    assert!(services.pending_message_waits(&[owner]).is_empty());

    execution.finish_callbacks();

    // Keep the selected route registered: it is the compilation close, not
    // owner filtering or route retirement, that terminates the receive.
    assert!(services.next_with_frontier(&[owner], &[owner]).is_none());
    let late = crate::ExecutionProgressOwner {
        activation: super::super::ActivationIdentity::fresh(),
        ..owner
    };
    assert!(services.register(late).is_err());
}

#[test]
fn unbound_executable_service_request_refuses_at_its_original_source() {
    let fixture = Fixture::new();
    let mut bodies = Bodies::default();
    bodies.functions.insert(key(1), host_effect_body());
    let product = bodies
        .execution_inputs(&fixture.image())
        .executable_product(&key(1));
    let request = input(product, 19);
    let fault = request.owner().unwrap_err();
    assert!(fault.message.contains("no Compiler service owner"));
    assert_eq!(fault.source_span(), request.request.identity.source_span);
    assert!(request.request.reply_slot.try_read().unwrap().is_none());
}

#[test]
fn compiler_service_unwind_keeps_the_original_unknown_outcome_slot() {
    let services = CompilerServices::default();
    let input = input(product(super::super::ActivationIdentity::fresh()), 13);
    let _route = route(&services, &input);
    let original = input.request.clone();
    let worker = std::thread::spawn({
        let publisher = services.publisher();
        move || publisher.publish(input).unwrap().wait()
    });
    let demand = next_demand(&services);
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        demand.serve(|input| {
            assert!(input.request.begin()?.is_none());
            panic!("original service cause");
        })
    }))
    .unwrap_err();
    assert_eq!(
        panic.downcast_ref::<&str>(),
        Some(&"original service cause")
    );
    let fault = worker.join().unwrap().unwrap_err();
    assert!(fault.message.contains("outcome is unknown"));
    assert_eq!(fault.source_span(), original.identity.source_span);
    assert!(matches!(
        original.reply_slot.try_read().unwrap().as_ref(),
        Some(HostCompletion::Unwound)
    ));
}

#[test]
fn compiler_service_unwind_after_receiver_drop_preserves_panic_and_releases_input() {
    let services = CompilerServices::default();
    let product = product(super::super::ActivationIdentity::fresh());
    let weak = Arc::downgrade(&product);
    let input = input(product, 14);
    let _route = route(&services, &input);
    let original = input.request.clone();
    let wait = services.publisher().publish(input).unwrap();
    let demand = next_demand(&services);
    drop(wait);
    let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        demand.serve(|input| {
            assert!(input.request.begin()?.is_none());
            panic!("panic with a stopped receiver");
        })
    }))
    .expect_err("delivery failure must not replace the service panic");
    assert_eq!(
        panic.downcast_ref::<&str>(),
        Some(&"panic with a stopped receiver")
    );
    assert!(matches!(
        original.reply_slot.try_read().unwrap().as_ref(),
        Some(HostCompletion::Unwound)
    ));
    assert!(
        weak.upgrade().is_none(),
        "the undelivered original input is released"
    );
    assert!(
        services.try_next().is_none(),
        "an unwound demand is never requeued"
    );
}

#[test]
fn cancelling_one_service_activation_preserves_sibling_admission_and_input_custody() {
    let services = CompilerServices::default();
    let publisher = services.publisher();
    let owner = super::super::ActivationIdentity::fresh();
    let original_product = product(owner);
    let original = input(Arc::clone(&original_product), 51);
    let _route = route(&services, &original);
    let request = original.request.clone();
    let wait = publisher.publish(original).unwrap();
    let sibling = input(product(super::super::ActivationIdentity::fresh()), 52);
    let _sibling_route = route(&services, &sibling);
    let sibling_wait = publisher.publish(sibling).unwrap();
    let retained = services.cancel_activation(crate::ExecutionProgressOwner {
        workspace: None,
        activation: owner,
    });
    let [PendingCompilerService::Workspace(retained)] = retained.as_slice() else {
        panic!("only the cancelled activation's input is retained");
    };
    assert!(Arc::ptr_eq(&retained.product, &original_product));
    assert!(retained.request.reply_slot.same_slot(&request.reply_slot));
    assert_eq!(
        wait.wait().unwrap_err().kind,
        super::super::FaultKind::CompilerServiceCancelled
    );
    next_demand(&services)
        .complete(Ok(super::super::WorkspaceReply::Unit))
        .unwrap();
    assert!(matches!(
        sibling_wait.wait(),
        Ok(super::super::WorkspaceReply::Unit)
    ));
    let late = publisher.publish(input(original_product, 53)).unwrap();
    assert_eq!(
        late.wait().unwrap_err().kind,
        super::super::FaultKind::CompilerServiceCancelled
    );
    assert!(services.try_next().is_none());
}

#[test]
fn nested_owner_progress_does_not_consume_suspended_owner_notifications() {
    let services = CompilerServices::default();
    let outer = crate::ExecutionProgressOwner {
        workspace: None,
        activation: super::super::ActivationIdentity::fresh(),
    };
    let nested = crate::ExecutionProgressOwner {
        workspace: None,
        activation: super::super::ActivationIdentity::fresh(),
    };
    let _outer_route = services.register(outer).unwrap();
    let _nested_route = services.register(nested).unwrap();
    let publisher = services.publisher();
    publisher.notify_native(outer);
    let worker = std::thread::spawn(move || publisher.notify_native(nested));
    assert!(matches!(
        services.next_for(&[nested]),
        Some(ExecutionProgress::NativeReady(identity)) if identity == nested
    ));
    worker.join().unwrap();
    assert!(matches!(
        services.try_next_for(&[outer]),
        Some(ExecutionProgress::NativeReady(identity)) if identity == outer
    ));
    assert!(services.try_next_for(&[outer, nested]).is_none());
}

#[test]
fn nested_service_delivery_preserves_the_suspended_owners_exact_demand() {
    let services = CompilerServices::default();
    let outer_input = input(product(super::super::ActivationIdentity::fresh()), 101);
    let nested_input = input(product(super::super::ActivationIdentity::fresh()), 202);
    let outer = crate::ExecutionProgressOwner {
        workspace: outer_input.request.identity.workspace,
        activation: outer_input.owner().unwrap(),
    };
    let nested = crate::ExecutionProgressOwner {
        workspace: nested_input.request.identity.workspace,
        activation: nested_input.owner().unwrap(),
    };
    let _outer_route = services.register(outer).unwrap();
    let _nested_route = services.register(nested).unwrap();
    let publisher = services.publisher();
    let outer_wait = publisher.publish(outer_input).unwrap();
    let nested_wait = publisher.publish(nested_input).unwrap();

    let ExecutionProgress::Compiler(nested_demand) = services.next_for(&[nested]).unwrap() else {
        panic!("the nested owner receives its Compiler demand");
    };
    assert_eq!(nested_demand.input().request.identity.operation, 202);
    nested_demand
        .complete(Ok(super::super::WorkspaceReply::Count(22)))
        .unwrap();
    assert!(services.try_next_for(&[nested]).is_none());
    assert!(matches!(
        nested_wait.wait().unwrap(),
        super::super::WorkspaceReply::Count(22)
    ));

    let ExecutionProgress::Compiler(outer_demand) = services.next_for(&[outer]).unwrap() else {
        panic!("the suspended owner retains its Compiler demand");
    };
    assert_eq!(outer_demand.input().request.identity.operation, 101);
    outer_demand
        .complete(Ok(super::super::WorkspaceReply::Count(11)))
        .unwrap();
    assert!(services.try_next_for(&[outer]).is_none());
    assert!(matches!(
        outer_wait.wait().unwrap(),
        super::super::WorkspaceReply::Count(11)
    ));
}

#[test]
fn closing_services_retains_queued_inputs_and_refuses_late_publication() {
    let services = CompilerServices::default();
    let publisher = services.publisher();
    let owner = super::super::ActivationIdentity::fresh();
    let product = product(owner);
    let first = input(Arc::clone(&product), 31);
    let _route = route(&services, &first);
    let second = input(Arc::clone(&product), 37);
    let original_first = first.request.clone();
    let original_second = second.request.clone();
    let first_wait = publisher.publish(first).unwrap();
    let second_wait = publisher.publish(second).unwrap();
    let retained = services.close();
    assert_eq!(retained.len(), 2);
    for (retained, original) in retained.iter().zip([&original_first, &original_second]) {
        let crate::PendingCompilerService::Workspace(retained) = retained else {
            panic!("this fixture issued only workspace requests");
        };
        assert_eq!(retained.owner().unwrap(), owner);
        assert!(Arc::ptr_eq(&retained.product, &product));
        assert_eq!(
            retained.request.identity.host_identity(),
            original.identity.host_identity()
        );
        assert_eq!(
            retained.request.identity.source_span,
            original.identity.source_span
        );
        assert!(retained.request.reply_slot.same_slot(&original.reply_slot));
        assert!(original.reply_slot.try_read().unwrap().is_none());
    }
    for (wait, original) in [
        (first_wait, &original_first),
        (second_wait, &original_second),
    ] {
        let fault = wait.wait().unwrap_err();
        assert_eq!(fault.source_span(), original.identity.source_span);
        assert_eq!(
            fault.kind,
            super::super::FaultKind::CompilerServiceCancelled
        );
    }
    assert!(services.try_next().is_none());
    assert!(services.next().is_none());
    assert!(services.close().is_empty());
    let late = input(product, 41);
    let original_late = late.request.clone();
    let refused = match publisher.publish(late) {
        Ok(_) => panic!("terminal service admission cannot reopen"),
        Err(refused) => refused,
    };
    assert_eq!(
        refused.input.request.identity.host_identity(),
        original_late.identity.host_identity()
    );
    assert!(
        refused
            .input
            .request
            .reply_slot
            .same_slot(&original_late.reply_slot)
    );
    assert_eq!(
        refused.reason.source_span(),
        original_late.identity.source_span
    );
    assert!(original_late.reply_slot.try_read().unwrap().is_none());
}

#[test]
fn requeued_message_wait_keeps_its_observation_and_original_reply_slot() {
    let services = CompilerServices::default();
    let publisher = services.publisher();
    let product = product(super::super::ActivationIdentity::fresh());
    let mut input = input(Arc::clone(&product), 43);
    let _route = route(&services, &input);
    input.request.operation = super::super::WorkspaceOperation::WaitForMessage;
    let original = input.request.clone();
    let wait = publisher.publish(input).unwrap();
    let mut demand = match services.next().expect("message wait demand") {
        ExecutionProgress::Compiler(demand) => demand,
        ExecutionProgress::NativeReady(_)
        | ExecutionProgress::CompilationService(_)
        | ExecutionProgress::Reply(_) => {
            panic!("no native activation is running")
        },
        ExecutionProgress::Query(_) => panic!("the fixture issued no executable query"),
    };
    let observation = jai_engine::WorkspaceStore::new()
        .prepare_active_compiler_message()
        .unwrap()
        .message_observation()
        .unwrap()
        .unwrap();
    demand.set_message_observation(observation.clone()).unwrap();
    demand.mark_handler_performed();
    let requeued = services.requeue_compiler_service(demand);
    assert!(
        requeued.is_ok(),
        "requeue refused request: {:?}",
        requeued
            .err()
            .map(|demand| demand.input().request.identity.host_identity())
    );

    let demand = match services.try_next().expect("requeued message wait") {
        ExecutionProgress::Compiler(demand) => demand,
        ExecutionProgress::NativeReady(_)
        | ExecutionProgress::CompilationService(_)
        | ExecutionProgress::Reply(_) => {
            panic!("no native activation is running")
        },
        ExecutionProgress::Query(_) => panic!("the fixture issued no executable query"),
    };
    assert!(
        demand.handler_performed(),
        "yield retains handler effects with the original request"
    );
    assert_eq!(
        demand.input().message_observation.as_ref(),
        Some(&observation)
    );
    assert!(
        demand
            .input()
            .request
            .reply_slot
            .same_slot(&original.reply_slot)
    );
    let requeued = services.requeue_compiler_service(demand);
    assert!(
        requeued.is_ok(),
        "requeue refused request: {:?}",
        requeued
            .err()
            .map(|demand| demand.input().request.identity.host_identity())
    );

    let retained = services.close();
    assert_eq!(retained.len(), 1);
    let PendingCompilerService::Workspace(input) = &retained[0] else {
        panic!("the pending request is a workspace service");
    };
    assert_eq!(input.message_observation.as_ref(), Some(&observation));
    assert_eq!(
        input.request.identity.host_identity(),
        original.identity.host_identity()
    );
    assert!(input.request.reply_slot.same_slot(&original.reply_slot));
    assert_eq!(
        wait.wait().unwrap_err().kind,
        super::super::FaultKind::CompilerServiceCancelled
    );
}

#[test]
fn compilation_retirement_wakes_a_native_callback_waiting_for_unserved_service() {
    let execution = Rc::new(crate::CompilationExecution::default());
    let machine = Machine::with_compilation_execution(
        jai_module_libraries::ProviderInputs::external_only(),
        Rc::clone(&execution),
    )
    .unwrap();
    let policy = Arc::clone(execution.policy());
    let services = execution.services();
    let publisher = services.publisher();
    let owner = super::super::ActivationIdentity::fresh();
    let product = product(owner);
    let _route = route(services, &input(Arc::clone(&product), 43));
    let original = input(Arc::clone(&product), 43).request;
    let mut fixture = Fixture::new();
    let s64 = fixture.primitive(PrimitiveType::S64);
    let signature = Arc::new(
        jai_ffi::NativeSignature::prepare(
            &fixture.types,
            &fixture.aggregates,
            &fixture.target,
            "parked_service",
            &jai_ffi::NativeSignatureKey {
                calling_convention: jai_semantic_model::ExecutableCallingConvention::C,
                has_context: false,
                arguments: Vec::new(),
                result: Some(s64),
                fixed_arguments: None,
                forced_sret: false,
            },
        )
        .unwrap(),
    );
    let (published, ready) = std::sync::mpsc::channel();
    let (completed, observed) = std::sync::mpsc::channel();
    let registration = jai_ffi::callback(
        signature,
        |_, _fp| panic!("the fixture enters on a foreign native thread"),
        {
            let policy = Arc::clone(&policy);
            let original = original.clone();
            move |_, _fp| {
                let _activation = policy.admit_callback().unwrap();
                let wait = publisher
                    .publish(CompilerServiceInput {
                        product: Arc::clone(&product),
                        request: original.clone(),
                        message_observation: None,
                    })
                    .unwrap();
                published.send(()).unwrap();
                completed.send(wait.wait()).unwrap();
                None
            }
        },
    )
    .unwrap();
    let address = registration.address().as_u64();
    execution.retain_callback(registration, &machine.world);
    let native = std::thread::spawn(move || {
        // SAFETY: registration created the contextless C () -> i64 callback;
        // execution retains its published trampoline across retirement.
        let callback: unsafe extern "C" fn() -> i64 = unsafe { std::mem::transmute(address) };
        jai_ffi::set_errno(41);
        // SAFETY: the callback has the C signature above and its trampoline
        // remains callable while the foreign thread is active.
        let returned = unsafe { callback() };
        (returned, jai_ffi::errno())
    });
    ready
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("the native callback published its exact demand");
    assert_eq!(policy.active_callbacks(), 1);
    execution.finish_callbacks();
    let fault = observed
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("retirement wakes the parked callback")
        .unwrap_err();
    assert_eq!(fault.source_span(), original.identity.source_span);
    assert_eq!(
        fault.kind,
        super::super::FaultKind::CompilerServiceCancelled
    );
    assert_eq!(native.join().unwrap(), (0, 41));
    assert_eq!(policy.active_callbacks(), 0);
    assert!(original.reply_slot.try_read().unwrap().is_none());
}

#[test]
fn undelivered_compiler_service_completion_retains_its_performed_result() {
    let services = CompilerServices::default();
    let input = input(product(super::super::ActivationIdentity::fresh()), 17);
    let _route = route(&services, &input);
    let original = input.request.clone();
    let wait = services.publisher().publish(input).unwrap();
    let demand = next_demand(&services);
    assert!(demand.input().request.begin().unwrap().is_none());
    let reply = super::super::WorkspaceReply::Bytes(vec![19, 47, 83]);
    demand.input().request.finish(Ok(reply.clone())).unwrap();
    drop(wait);
    let retained = demand.complete(Ok(reply)).unwrap_err();
    assert!(
        retained
            .input
            .request
            .reply_slot
            .same_slot(&original.reply_slot)
    );
    assert!(matches!(
        retained.reply,
        Ok(super::super::WorkspaceReply::Bytes(bytes)) if bytes == [19, 47, 83]
    ));
    assert!(matches!(
        original.retained_reply().unwrap(),
        Some(Ok(super::super::RetainedWorkspaceReply::Bytes(bytes))) if bytes == [19, 47, 83]
    ));
}

#[test]
fn parked_receivers_do_not_wake_a_supplier_wait_or_lose_their_replies() {
    use std::collections::BTreeSet;
    let services = CompilerServices::default();
    let publisher = services.publisher();
    let first = input(product(super::super::ActivationIdentity::fresh()), 401);
    let second = input(product(super::super::ActivationIdentity::fresh()), 402);
    let owners = [
        first.progress_owner().unwrap(),
        second.progress_owner().unwrap(),
    ];
    let _first_route = route(&services, &first);
    let _second_route = route(&services, &second);
    let first_request = first.request.clone();
    let second_request = second.request.clone();
    let first_wait = publisher.publish(first).unwrap();
    let second_wait = publisher.publish(second).unwrap();
    for owner in owners {
        let Some(ExecutionProgress::Compiler(mut demand)) = services.try_next_for(&[owner]) else {
            panic!("the original receiver must be queued");
        };
        demand.mark_source_attachment_parked();
        assert!(services.requeue_compiler_service(demand).is_ok());
    }
    assert!(!services.wait_for_supplier_progress(&owners, &[], &[], &BTreeSet::new()));
    let frontier = crate::SourceProgressFrontier {
        owners: &owners,
        resumes: &owners,
        retry_parked: &[],
        callbacks: Some(&[]),
    };
    assert!(services.observe_source_inboxes(&frontier).ready.is_empty());
    assert!(services.try_next_source(&frontier).is_none());
    let first_only = crate::SourceProgressFrontier {
        retry_parked: &owners[..1],
        ..frontier
    };
    let Some(ExecutionProgress::Compiler(held)) = services.try_next_source(&first_only) else {
        panic!("an explicit original-owner retry may take its own head");
    };
    assert!(
        first_request
            .reply_slot
            .same_slot(&held.input().request.reply_slot)
    );
    let hold = held.hold_callout().unwrap();
    assert!(!services.wait_for_supplier_progress(&owners, &owners[..1], &[], &BTreeSet::new()));
    drop(hold);
    assert!(services.requeue_compiler_service(held).is_ok());
    let supplier = crate::ExecutionProgressOwner {
        workspace: None,
        activation: super::super::ActivationIdentity::fresh(),
    };
    let _supplier_route = services.register(supplier).unwrap();
    let (release, start) = std::sync::mpsc::sync_channel(0);
    let producer = std::thread::spawn(move || {
        start.recv().unwrap();
        publisher.notify_native(supplier);
    });
    assert!(!services.wait_for_supplier_progress(
        &[owners[0], owners[1], supplier],
        &[],
        &[],
        &BTreeSet::new()
    ));
    release.send(()).unwrap();
    assert!(services.wait_for_supplier_progress(
        &[owners[0], owners[1], supplier],
        &[supplier],
        &[],
        &BTreeSet::new()
    ));
    let snapshot = services.observe_source_inboxes(&frontier);
    assert!(snapshot.parked_files.contains(&owners[0]));
    assert!(snapshot.parked_files.contains(&owners[1]));
    assert_eq!(snapshot.retry_due, BTreeSet::from(owners));
    let supplier_frontier = crate::SourceProgressFrontier {
        owners: &[owners[0], owners[1], supplier],
        resumes: &[supplier],
        retry_parked: &[],
        callbacks: Some(&[]),
    };
    assert!(
        matches!(services.try_next_source(&supplier_frontier), Some(ExecutionProgress::NativeReady(owner)) if owner == supplier)
    );
    producer.join().unwrap();
    for (owner, request, count) in [
        (owners[0], first_request, 41),
        (owners[1], second_request, 42),
    ] {
        let Some(ExecutionProgress::Compiler(demand)) = services.try_next_for(&[owner]) else {
            panic!("supplier progress must not replace a receiver");
        };
        assert!(
            request
                .reply_slot
                .same_slot(&demand.input().request.reply_slot)
        );
        assert_eq!(
            request.identity.operation,
            demand.input().request.identity.operation
        );
        demand
            .complete(Ok(super::super::WorkspaceReply::Count(count)))
            .unwrap();
    }
    assert!(matches!(
        first_wait.wait(),
        Ok(super::super::WorkspaceReply::Count(41))
    ));
    assert!(matches!(
        second_wait.wait(),
        Ok(super::super::WorkspaceReply::Count(42))
    ));
}
