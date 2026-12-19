use super::*;

pub(super) fn signal_poll_order(start: usize) -> [usize; 2] {
    [start % 2, (start + 1) % 2]
}

pub(super) fn next_poll_turn(start: usize, selected: Option<usize>) -> usize {
    selected.map_or((start + 1) % 2, |index| (index + 1) % 2)
}

pub(super) fn poll_owner_signal(
    owner: &mut Option<MessageStream>,
    context: &mut Context<'_>,
) -> Option<Signal> {
    owner
        .as_mut()
        .and_then(|stream| match Pin::new(stream).poll_next(context) {
            Poll::Ready(value) => Some(Signal::Owner(value)),
            Poll::Pending => None,
        })
}

pub(super) fn poll_property_signal(
    properties: &mut Option<MessageStream>,
    context: &mut Context<'_>,
) -> Option<Signal> {
    properties
        .as_mut()
        .and_then(|stream| match Pin::new(stream).poll_next(context) {
            Poll::Ready(value) => Some(Signal::Properties(value)),
            Poll::Pending => None,
        })
}

pub(super) fn poll_other_signal(
    jobs: &mut Option<MessageStream>,
    properties: &mut Option<MessageStream>,
    poll_turn: &mut usize,
    context: &mut Context<'_>,
) -> Option<Signal> {
    let start = *poll_turn;
    for index in signal_poll_order(start) {
        let signal = match index {
            0 => jobs
                .as_mut()
                .and_then(|stream| match Pin::new(stream).poll_next(context) {
                    Poll::Ready(value) => Some(Signal::Job(value)),
                    Poll::Pending => None,
                }),
            _ => properties
                .as_mut()
                .and_then(|stream| match Pin::new(stream).poll_next(context) {
                    Poll::Ready(value) => Some(Signal::Properties(value)),
                    Poll::Pending => None,
                }),
        };
        if signal.is_some() {
            *poll_turn = next_poll_turn(start, Some(index));
            return signal;
        }
    }
    *poll_turn = next_poll_turn(start, None);
    None
}

pub(super) async fn next_signal(
    events: &mut Events,
    deadline: Instant,
    phase: FixturePhase,
) -> Result<Signal, FixtureFailure> {
    tokio::select! {
        biased;
        signal = next_owner_signal(&mut events.owner_changes, deadline, phase) => signal,
        signal = next_other_signal(
            &mut events.jobs,
            &mut events.properties,
            &mut events.poll_turn,
            deadline,
            phase,
        ) => signal,
    }
}

pub(super) fn handle_signal(
    signal: Signal,
    events: &mut Events,
    authority: &mut ManagerAuthority,
    unit: &str,
    phase: FixturePhase,
) -> Result<(), FixtureFailure> {
    let result = match signal {
        Signal::Owner(None) => Err(FixtureFailure::new(
            phase,
            FixtureFailureClass::Transport,
            "D-Bus NameOwnerChanged stream closed",
        )),
        Signal::Owner(Some(signal)) => handle_owner_signal(signal, authority, phase),
        Signal::Job(None) => Err(FixtureFailure::new(
            phase,
            FixtureFailureClass::Transport,
            "systemd JobRemoved stream closed",
        )),
        Signal::Job(Some(signal)) => handle_job_signal(signal, events, unit, phase),
        Signal::Properties(None) => Err(FixtureFailure::new(
            phase,
            FixtureFailureClass::Transport,
            "systemd PropertiesChanged stream closed",
        )),
        Signal::Properties(Some(signal)) => handle_property_signal(signal, events, phase),
    };
    if result.is_err() {
        events.poisoned = true;
    }
    result
}

pub(super) fn handle_owner_signal(
    signal: zbus::Result<Message>,
    authority: &mut ManagerAuthority,
    phase: FixturePhase,
) -> Result<(), FixtureFailure> {
    let signal = signal.map_err(|error| {
        FixtureFailure::new(
            phase,
            FixtureFailureClass::Transport,
            format!("read manager owner signal: {error}"),
        )
    })?;
    let (name, old_owner, new_owner): (String, String, String) = signal
        .body()
        .deserialize()
        .map_err(|error| protocol_error(phase, format!("decode NameOwnerChanged: {error}")))?;
    if name != MANAGER_NAME {
        return Err(protocol_error(
            phase,
            "owner stream returned another well-known name",
        ));
    }
    let old_owner = (!old_owner.is_empty()).then_some(old_owner);
    let new_owner = (!new_owner.is_empty()).then_some(new_owner);
    record_owner_change(authority, old_owner, new_owner, phase)
}

pub(super) fn establish_manager_owner(
    authority: &mut ManagerAuthority,
    owner: String,
    phase: FixturePhase,
) -> Result<(), FixtureFailure> {
    if !owner.starts_with(':')
        || authority.lost
        || authority.initial_change.as_ref().is_some_and(|(old, new)| {
            old.as_deref() == Some(&owner) || new.as_deref() != Some(&owner)
        })
    {
        authority.lost = true;
        return Err(authority_error(
            phase,
            "user-manager owner was absent or changed during initial lookup",
        ));
    }
    authority.owner = Some(owner);
    authority.initial_change = None;
    Ok(())
}

pub(super) fn record_owner_change(
    authority: &mut ManagerAuthority,
    old_owner: Option<String>,
    new_owner: Option<String>,
    phase: FixturePhase,
) -> Result<(), FixtureFailure> {
    match authority.owner.as_deref() {
        None => {
            let change = (old_owner, new_owner);
            if authority
                .initial_change
                .as_ref()
                .is_some_and(|previous| previous != &change)
            {
                authority.lost = true;
                return Err(authority_error(
                    phase,
                    "multiple manager ownership changes raced the initial lookup",
                ));
            }
            authority.initial_change = Some(change);
            Ok(())
        },
        Some(owner)
            if old_owner.as_deref() != Some(owner) || new_owner.as_deref() != Some(owner) =>
        {
            authority.lost = true;
            Err(authority_error(
                phase,
                "systemd unique-name authority changed",
            ))
        },
        Some(_) => Ok(()),
    }
}

pub(super) fn handle_job_signal(
    signal: zbus::Result<Message>,
    events: &mut Events,
    unit: &str,
    phase: FixturePhase,
) -> Result<(), FixtureFailure> {
    let signal = signal.map_err(|error| {
        FixtureFailure::new(
            phase,
            FixtureFailureClass::Transport,
            format!("read JobRemoved: {error}"),
        )
    })?;
    let (_id, path, removed_unit, result): (u32, OwnedObjectPath, String, String) = signal
        .body()
        .deserialize()
        .map_err(|error| protocol_error(phase, format!("decode JobRemoved: {error}")))?;
    record_job_removed(
        events,
        unit,
        JobRemoved {
            path,
            unit: removed_unit,
            result,
        },
        phase,
    )
}

pub(super) fn record_job_removed(
    events: &mut Events,
    unit: &str,
    event: JobRemoved,
    phase: FixturePhase,
) -> Result<(), FixtureFailure> {
    if event.unit != unit {
        return Err(protocol_error(
            phase,
            "JobRemoved named another fixture unit",
        ));
    }
    if events
        .pending_job
        .as_ref()
        .is_some_and(|previous| previous != &event)
    {
        return Err(protocol_error(
            phase,
            "multiple unmatched JobRemoved events for one fixture unit",
        ));
    }
    events.pending_job = Some(event);
    Ok(())
}

pub(super) fn handle_property_signal(
    signal: zbus::Result<Message>,
    events: &mut Events,
    phase: FixturePhase,
) -> Result<(), FixtureFailure> {
    let signal = signal.map_err(|error| {
        FixtureFailure::new(
            phase,
            FixtureFailureClass::Transport,
            format!("read PropertiesChanged: {error}"),
        )
    })?;
    let path = signal
        .header()
        .path()
        .map(ToString::to_string)
        .unwrap_or_default();
    let (_interface, ..): (String, HashMap<String, OwnedValue>, Vec<String>) = signal
        .body()
        .deserialize()
        .map_err(|error| protocol_error(phase, format!("decode PropertiesChanged: {error}")))?;
    let expected_path = events.properties_path.clone().unwrap_or_default();
    mark_properties_changed(events, &path, &expected_path, phase)
}

pub(super) fn mark_properties_changed(
    events: &mut Events,
    path: &str,
    expected_path: &str,
    phase: FixturePhase,
) -> Result<(), FixtureFailure> {
    if path != expected_path {
        return Err(protocol_error(
            phase,
            "property event named another service path",
        ));
    }
    events.unit_changed = true;
    Ok(())
}

pub(super) fn take_snapshot_dirty(events: &mut Events) -> bool {
    std::mem::take(&mut events.unit_changed)
}

pub(super) fn verify_job(
    event: &JobRemoved,
    expected: &OwnedObjectPath,
    unit: &str,
    phase: FixturePhase,
) -> Result<(), FixtureFailure> {
    if event.path != *expected || event.unit != unit {
        return Err(protocol_error(
            phase,
            "JobRemoved did not match accepted job path and unit",
        ));
    }
    if event.result != "done" {
        return Err(FixtureFailure::new(
            phase,
            FixtureFailureClass::Admission,
            format!("systemd job completed with result {:?}", event.result),
        ));
    }
    Ok(())
}

pub(super) enum Signal {
    Owner(Option<zbus::Result<Message>>),
    Job(Option<zbus::Result<Message>>),
    Properties(Option<zbus::Result<Message>>),
}
