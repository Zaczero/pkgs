use super::*;

#[test]
fn early_job_completion_is_retained_until_the_reply_binds_its_path() {
    let unit = "jai-native-capture-7001-42.service";
    let expected = object_path("42");
    let mut events = Events::default();
    record_job_removed(
        &mut events,
        unit,
        job(expected.clone(), unit, "done"),
        FixturePhase::Admission,
    )
    .unwrap();
    assert_eq!(events.pending_job.as_ref().unwrap().path, expected);
    verify_job(
        events.pending_job.as_ref().unwrap(),
        &expected,
        unit,
        FixturePhase::Admission,
    )
    .unwrap();
}

#[test]
fn unmatched_or_failed_job_completion_is_rejected() {
    let unit = "jai-native-capture-7001-42.service";
    let expected = object_path("42");
    let unmatched = job(object_path("43"), unit, "done");
    assert_eq!(
        verify_job(&unmatched, &expected, unit, FixturePhase::Admission)
            .unwrap_err()
            .class,
        FixtureFailureClass::Protocol
    );
    let failed = job(expected.clone(), unit, "failed");
    assert_eq!(
        verify_job(&failed, &expected, unit, FixturePhase::Admission)
            .unwrap_err()
            .class,
        FixtureFailureClass::Admission
    );
}

#[test]
fn conflicting_early_job_completions_do_not_replace_the_first() {
    let unit = "jai-native-capture-7001-42.service";
    let first = job(object_path("42"), unit, "done");
    let second = job(object_path("43"), unit, "done");
    let mut events = Events::default();
    record_job_removed(&mut events, unit, first.clone(), FixturePhase::Admission).unwrap();
    assert_eq!(
        record_job_removed(&mut events, unit, second, FixturePhase::Admission)
            .unwrap_err()
            .detail,
        "multiple unmatched JobRemoved events for one fixture unit"
    );
    assert_eq!(events.pending_job, Some(first));
}

#[test]
fn continuously_ready_signal_streams_rotate_across_queue_capacity() {
    let mut turn = 0;
    let mut selected_counts = [0; 2];
    for _ in 0..130 {
        let selected = signal_poll_order(turn)[0];
        selected_counts[selected] += 1;
        turn = next_poll_turn(turn, Some(selected));
    }
    assert_eq!(selected_counts, [65, 65]);
}

#[test]
fn manager_owner_change_precedes_a_ready_rpc_reply() {
    let operation = std::future::ready(Ok::<(), FixtureFailure>(()));
    tokio::pin!(operation);
    let owner = std::future::ready(Ok::<_, FixtureFailure>(Signal::Owner(None)));
    let other = std::future::pending();
    let mut step = std::pin::pin!(next_await_step(operation.as_mut(), owner, other, true));
    let mut context = Context::from_waker(std::task::Waker::noop());
    assert!(matches!(
        step.as_mut().poll(&mut context),
        Poll::Ready(AwaitStep::Owner(Ok(Signal::Owner(None))))
    ));
}

#[test]
fn pending_rpc_progresses_after_more_than_one_signal_queue_of_events() {
    let processed = std::rc::Rc::new(std::cell::Cell::new(0));
    let operation_count = std::rc::Rc::clone(&processed);
    let operation = std::future::poll_fn(move |_| {
        if operation_count.get() >= 65 {
            Poll::Ready(Ok::<(), FixtureFailure>(()))
        } else {
            Poll::Pending
        }
    });
    tokio::pin!(operation);
    let mut operation_first = true;
    let mut finished = false;
    let mut context = Context::from_waker(std::task::Waker::noop());

    for _ in 0..67 {
        let owner = std::future::pending();
        let other = std::future::ready(Ok::<_, FixtureFailure>(Signal::Job(None)));
        let mut step = std::pin::pin!(next_await_step(
            operation.as_mut(),
            owner,
            other,
            operation_first,
        ));
        operation_first = !operation_first;
        match step.as_mut().poll(&mut context) {
            Poll::Ready(AwaitStep::Other(Ok(Signal::Job(None)))) => {
                processed.set(processed.get() + 1);
            },
            Poll::Ready(AwaitStep::Operation(Ok(()))) => {
                finished = true;
                break;
            },
            _ => panic!("scripted event/RPC scheduler made no progress"),
        }
    }

    assert!(finished);
    assert!((65..=66).contains(&processed.get()));
}

#[test]
fn manager_owner_race_must_match_the_baseline_reply() {
    let mut authority = ManagerAuthority::default();
    record_owner_change(
        &mut authority,
        None,
        Some(":1.42".to_owned()),
        FixturePhase::Startup,
    )
    .unwrap();
    establish_manager_owner(&mut authority, ":1.42".to_owned(), FixturePhase::Startup).unwrap();
    assert_eq!(authority.owner.as_deref(), Some(":1.42"));
    assert!(!authority.lost);

    let mut stale = ManagerAuthority::default();
    record_owner_change(
        &mut stale,
        None,
        Some(":1.43".to_owned()),
        FixturePhase::Startup,
    )
    .unwrap();
    assert_eq!(
        establish_manager_owner(&mut stale, ":1.42".to_owned(), FixturePhase::Startup)
            .unwrap_err()
            .class,
        FixtureFailureClass::AuthorityLost
    );
    assert!(stale.lost);
}

#[test]
fn manager_owner_loss_is_irreversible_after_baseline() {
    let mut authority = ManagerAuthority {
        owner: Some(":1.42".to_owned()),
        ..ManagerAuthority::default()
    };
    assert_eq!(
        record_owner_change(
            &mut authority,
            Some(":1.42".to_owned()),
            Some(":1.43".to_owned()),
            FixturePhase::Running,
        )
        .unwrap_err()
        .class,
        FixtureFailureClass::AuthorityLost
    );
    assert!(authority.lost);
    assert_eq!(
        establish_manager_owner(&mut authority, ":1.43".to_owned(), FixturePhase::Running)
            .unwrap_err()
            .class,
        FixtureFailureClass::AuthorityLost
    );
}

#[test]
fn cancelled_or_transport_failed_rpc_poisoning_is_distinct_from_replies() {
    for class in [
        FixtureFailureClass::Deadline,
        FixtureFailureClass::Transport,
        FixtureFailureClass::AuthorityLost,
        FixtureFailureClass::Io,
    ] {
        assert!(poisons_connection(class), "{class:?}");
    }
    for class in [
        FixtureFailureClass::Admission,
        FixtureFailureClass::Collision,
        FixtureFailureClass::Protocol,
    ] {
        assert!(!poisons_connection(class), "{class:?}");
    }
    assert_eq!(
        next_health(
            Health::Usable,
            false,
            false,
            Some(FixtureFailureClass::Deadline)
        ),
        Health::Poisoned
    );
    let accepted = StartEvidence::Accepted {
        job: object_path("42"),
    };
    let after_partial_send = next_health(
        Health::Usable,
        false,
        false,
        Some(FixtureFailureClass::Deadline),
    );
    assert!(!can_stop(after_partial_send, &accepted));
    assert_eq!(
        next_health(
            Health::Usable,
            false,
            false,
            Some(FixtureFailureClass::Admission)
        ),
        Health::Usable
    );
    assert_eq!(
        next_health(Health::Usable, true, false, None),
        Health::Poisoned
    );
}

#[test]
fn property_changes_dirty_only_the_exact_service_snapshot() {
    let path = "/org/freedesktop/systemd1/unit/jai_2dnative_2dcapture_2d7001_2d42_2eservice";
    let mut events = Events {
        properties_path: Some(path.to_owned()),
        ..Events::default()
    };
    mark_properties_changed(&mut events, path, path, FixturePhase::Admission).unwrap();
    assert!(events.unit_changed);
    assert!(take_snapshot_dirty(&mut events));
    assert!(!take_snapshot_dirty(&mut events));
    assert_eq!(
        mark_properties_changed(
            &mut events,
            "/org/freedesktop/systemd1/unit/other.service",
            path,
            FixturePhase::Admission,
        )
        .unwrap_err()
        .class,
        FixtureFailureClass::Protocol
    );
}
