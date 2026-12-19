use super::*;

fn seed_message_capacity(
    store: &mut WorkspaceStore,
    workspace: WorkspaceHandle,
    capacity_hint: usize,
    required: usize,
) -> (usize, usize) {
    let mut messages = Vec::with_capacity(capacity_hint);
    let capacity = messages.capacity();
    let len = capacity - required + 1;
    assert!(len <= capacity);
    for sequence in 0..len {
        messages.push(WorkspaceMessage::ordinary(
            sequence as u64,
            workspace,
            WorkspaceMessageKind::Error,
            String::new(),
            WorkspaceMessagePayload::Error {
                diagnostic: String::new(),
                location: None,
            },
        ));
    }
    let record = store.record_mut(workspace).unwrap();
    record.messages = messages;
    store.next_message_sequence = len as u64;
    (len, capacity)
}

#[test]
fn message_slot_reservation_covers_append_count_and_retained_terminal_slots() {
    for (count, retain_capacity) in [(1, 2), (2, 2)] {
        let mut store = WorkspaceStore::new();
        let workspace = store.create("message-reservation").unwrap();
        let capacity_hint = 8;
        let required = count + retain_capacity;
        let (expected_len, initial_capacity) =
            seed_message_capacity(&mut store, workspace, capacity_hint, required);
        assert_eq!(
            expected_len + required - 1,
            initial_capacity,
            "the fixture starts exactly one slot short"
        );
        let original_sequence = store.next_message_sequence;
        let drafts = (0..count)
            .map(|index| {
                WorkspaceMessageDraft::ordinary(
                    WorkspaceMessageKind::Error,
                    format!("published-{index}"),
                    WorkspaceMessagePayload::Error {
                        diagnostic: format!("published-{index}"),
                        location: None,
                    },
                )
            })
            .collect::<Vec<_>>();

        let slots = store
            .admit_message_slots(workspace, count, retain_capacity)
            .unwrap();
        let record = slots.store.records[workspace.slot as usize]
            .as_ref()
            .unwrap();
        let len_before_publish = record.messages.len();
        let capacity_before_publish = record.messages.capacity();
        assert_eq!(len_before_publish, expected_len);
        assert!(
            capacity_before_publish >= len_before_publish + count + retain_capacity,
            "admission must reserve appended and retained terminal slots before publication"
        );

        let store = slots.publish(drafts.into_iter());
        let record = store.record(workspace).unwrap();
        assert_eq!(record.messages.capacity(), capacity_before_publish);
        assert_eq!(record.messages.len(), len_before_publish + count);
        assert_eq!(
            store.next_message_sequence,
            original_sequence + count as u64
        );
        assert!(
            record.messages[expected_len..]
                .iter()
                .enumerate()
                .all(|(index, message)| message.sequence == original_sequence + index as u64)
        );
    }
}

#[test]
fn zero_count_reservation_does_not_change_message_storage_or_sequence() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("zero-message-reservation").unwrap();
    let len = store.record(workspace).unwrap().messages.len();
    let capacity = store.record(workspace).unwrap().messages.capacity();
    let sequence = store.next_message_sequence;

    let store = store
        .admit_message_slots(workspace, 0, 0)
        .unwrap()
        .publish(std::iter::empty());

    assert_eq!(store.record(workspace).unwrap().messages.len(), len);
    assert_eq!(
        store.record(workspace).unwrap().messages.capacity(),
        capacity
    );
    assert_eq!(store.next_message_sequence, sequence);
}

#[test]
fn retained_capacity_overflow_is_rejected_without_workspace_changes() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("retained-capacity-overflow").unwrap();
    let len = store.record(workspace).unwrap().messages.len();
    let capacity = store.record(workspace).unwrap().messages.capacity();
    let sequence = store.next_message_sequence;

    assert!(matches!(
        store.preflight_message_slots(workspace, 1, usize::MAX),
        Err(WorkspaceError::SequenceExhausted)
    ));
    assert_eq!(store.record(workspace).unwrap().messages.len(), len);
    assert_eq!(
        store.record(workspace).unwrap().messages.capacity(),
        capacity
    );
    assert_eq!(store.next_message_sequence, sequence);
}

#[test]
fn sequence_overflow_is_rejected_before_message_capacity_changes() {
    let mut store = WorkspaceStore::new();
    let workspace = store.create("message-sequence-overflow").unwrap();
    let len = store.record(workspace).unwrap().messages.len();
    let capacity = store.record(workspace).unwrap().messages.capacity();
    store.next_message_sequence = u64::MAX;

    assert!(matches!(
        store.preflight_message_slots(workspace, 1, 2),
        Err(WorkspaceError::SequenceExhausted)
    ));
    assert_eq!(store.record(workspace).unwrap().messages.len(), len);
    assert_eq!(
        store.record(workspace).unwrap().messages.capacity(),
        capacity
    );
    assert_eq!(store.next_message_sequence, u64::MAX);
}
