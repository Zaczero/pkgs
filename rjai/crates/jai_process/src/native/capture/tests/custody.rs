use super::*;

#[test]
fn capture_guard_drop_retains_diagnostics_without_waiting_or_spawning() {
    let (writer, reader) = super::capture_custody::tests::model();
    writer.begin_descendant_installation().unwrap();
    writer.register_descendant(3102).unwrap();
    assert!(
        std::panic::catch_unwind(move || {
            let (sender, receiver) = mpsc::sync_channel(CAPTURE_EVENT_QUEUE);
            let mut guard = CaptureGuard::prepared(sender, receiver);
            guard.receipt = Some(writer);
            for _ in 0..CAPTURE_EVENT_QUEUE {
                guard
                    .sender
                    .as_ref()
                    .unwrap()
                    .send(CaptureEvent::Done { stdout: true })
                    .unwrap();
            }
            panic!("unwind inert full-queue guard; no child or pid installed");
        })
        .is_err()
    );
    let super::capture_custody::CaptureRecord::Owned {
        helper,
        descendant,
        teardown,
        fault,
    } = reader.snapshot().record
    else {
        panic!("owned model")
    };
    assert_eq!(helper, super::capture_custody::ChildSlot::Pending(3101));
    assert_eq!(
        descendant,
        super::capture_custody::DescendantSlot::Registered(
            super::capture_custody::ChildSlot::Pending(3102),
        )
    );
    assert_eq!(teardown, super::capture_custody::Teardown::InProgress);
    assert_eq!(fault, None);
}

#[test]
fn cleanup_retains_waiter_faults_after_cancellation() {
    for (fault, expected) in [
        (
            CaptureFault::ChildWaiterError,
            "synthetic child wait failure",
        ),
        (CaptureFault::ChildWaiterPanic, "child waiter panicked"),
    ] {
        let (sender, receiver) = mpsc::sync_channel(1);
        let mut guard = CaptureGuard::prepared(sender.clone(), receiver);
        guard.waiter = Some(
            spawn_capture_waiter(0, sender, "closed-waiter-queue", CaptureOptions {
                fault: Some(fault),
            })
            .expect("spawn injected waiter"),
        );
        let mut failure = Some(NativeChildFailure::new(
            NativeChildOperation::Observe,
            "closed-waiter-queue",
            NativeChildCause::TimedOut {
                duration: Duration::from_millis(20),
            },
        ));
        guard.cleanup("closed-waiter-queue", &mut failure);
        let failure = failure.unwrap();
        assert!(matches!(failure.cause(), NativeChildCause::TimedOut { .. }));
        assert_eq!(failure.cleanup().len(), 1);
        assert!(failure.cleanup()[0].to_string().contains(expected));
    }
}
