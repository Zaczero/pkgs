//! Source priority and actual native-entry cuts at the shared frontier.

use super::*;

fn priority(source: u64) -> EffectOrderKey {
    EffectOrderKey {
        workspace_generation: 1,
        phase_rank: 3,
        root_source_order: Some(source),
        expansion_path: Arc::from([crate::EffectSourcePosition {
            source_path: Arc::from([7]),
            expression: None,
        }]),
        local_event_sequence: 0,
    }
}

#[test]
fn native_cut_does_not_turn_source_priority_into_a_pairwise_comparator() {
    let clock = Arc::new(ExecutionCausalClock::default());
    let earlier = clock.source_domain(priority(1));
    let entered_later = clock.source_domain(priority(2));
    entered_later.enter().unwrap();
    let native = clock.observe_native_entry().unwrap();
    // The source frontier is the earlier queued root, not the later entered
    // peer. Its entry did not precede this actual external observation.
    for positions in [
        vec![
            entered_later.position(),
            native.position(),
            earlier.position(),
        ],
        vec![
            earlier.position(),
            entered_later.position(),
            native.position(),
        ],
    ] {
        let selected = select_execution_frontier(&positions).unwrap().unwrap();
        assert!(matches!(
            positions[selected],
            ExecutionOrderPosition::Native { .. }
        ));
    }
    earlier.enter().unwrap();
    let positions = [earlier.position(), native.position()];
    let selected = select_execution_frontier(&positions).unwrap().unwrap();
    assert!(matches!(
        positions[selected],
        ExecutionOrderPosition::Native { .. },
    ));
    assert_eq!(
        select_execution_frontier(&[entered_later.position(), earlier.position()]),
        Ok(Some(1)),
        "source-only selection still uses the original source priority",
    );
}

#[test]
fn later_equal_positions_do_not_hide_an_earlier_frontier() {
    let clock = Arc::new(ExecutionCausalClock::default());
    let earlier = clock.source_domain(priority(1));
    let later = clock.source_domain(priority(2));
    let equal_later = clock.source_domain(priority(2));
    for positions in [
        [later.position(), equal_later.position(), earlier.position()],
        [earlier.position(), equal_later.position(), later.position()],
    ] {
        let selected = select_execution_frontier(&positions).unwrap().unwrap();
        assert!(matches!(
            positions[selected],
            ExecutionOrderPosition::Source { priority: selected, .. }
                if *selected == priority(1)
        ));
    }
    assert!(select_execution_frontier(&[later.position(), equal_later.position()]).is_err());

    let native = clock.observe_native_entry().unwrap();
    let later_native = clock.observe_native_entry().unwrap();
    assert_eq!(
        select_execution_frontier(&[
            later_native.position(),
            later_native.position(),
            native.position(),
        ]),
        Ok(Some(2)),
        "a later duplicate is not the next observed native entry",
    );
}

#[test]
fn an_observed_native_frontier_can_progress_before_unentered_source_ties() {
    let clock = Arc::new(ExecutionCausalClock::default());
    let first = clock.source_domain(priority(1));
    let second = clock.source_domain(priority(1));
    let native = clock.observe_native_entry().unwrap();
    for positions in [[first.position(), second.position(), native.position()], [
        native.position(),
        second.position(),
        first.position(),
    ]] {
        let selected = select_execution_frontier(&positions).unwrap().unwrap();
        assert!(matches!(
            positions[selected],
            ExecutionOrderPosition::Native { .. }
        ));
    }

    // Once either tied candidate actually entered before a later native
    // observation, that source ambiguity must be resolved first.
    first.enter().unwrap();
    let later_native = clock.observe_native_entry().unwrap();
    for positions in [
        [first.position(), second.position(), later_native.position()],
        [second.position(), first.position(), later_native.position()],
    ] {
        assert!(select_execution_frontier(&positions).is_err());
    }
    assert_eq!(
        select_execution_frontier(&[
            later_native.position(),
            later_native.position(),
            first.position(),
        ]),
        Ok(Some(2)),
        "an earlier entered source does not depend on later native ambiguity",
    );
}

#[test]
fn children_share_the_entered_domain_sequence_without_reissuing_its_cut() {
    let clock = Arc::new(ExecutionCausalClock::default());
    let parent = clock.source_domain(priority(9));
    assert!(parent.next_order().is_err());
    let original = parent.enter().unwrap();
    let child = Arc::clone(&parent);
    let native = clock.observe_native_entry().unwrap();
    assert_eq!(child.enter(), Ok(original));
    assert_eq!(
        [parent.next_order().unwrap(), child.next_order().unwrap()],
        [
            AdmittedEffectOrder::Source {
                priority: priority(9),
                entered: original,
            },
            AdmittedEffectOrder::Source {
                priority: EffectOrderKey {
                    local_event_sequence: 1,
                    ..priority(9)
                },
                entered: original,
            },
        ],
    );
    assert_eq!(
        select_execution_frontier(&[native.position(), parent.position()]),
        Ok(Some(1)),
        "the genuine entered ancestor precedes the later native observation",
    );
    assert_ne!(native.admission_cut(), Some(original));
}
