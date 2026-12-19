use std::cell::RefCell;
use std::collections::VecDeque;
use std::io::ErrorKind;
use std::rc::Rc;

use super::*;

#[derive(Clone, Debug)]
enum WriteAction {
    Accept(usize),
    Zero,
    Fail(ErrorKind, &'static str),
}

#[derive(Clone, Debug)]
enum SyncAction {
    Success,
    Fail(ErrorKind, &'static str),
}

#[derive(Default)]
struct SinkState {
    bytes: Vec<u8>,
    writes: VecDeque<WriteAction>,
    syncs: VecDeque<SyncAction>,
    write_calls: usize,
    sync_calls: usize,
}

#[derive(Clone, Default)]
struct ScriptedSink(Rc<RefCell<SinkState>>);

impl ScriptedSink {
    fn write_action(&self, action: WriteAction) {
        self.0.borrow_mut().writes.push_back(action);
    }

    fn sync_action(&self, action: SyncAction) {
        self.0.borrow_mut().syncs.push_back(action);
    }
}

impl Write for ScriptedSink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let mut state = self.0.borrow_mut();
        state.write_calls += 1;
        match state
            .writes
            .pop_front()
            .unwrap_or(WriteAction::Accept(bytes.len()))
        {
            WriteAction::Accept(count) => {
                let count = count.min(bytes.len());
                state.bytes.extend_from_slice(&bytes[..count]);
                Ok(count)
            },
            WriteAction::Zero => Ok(0),
            WriteAction::Fail(kind, message) => Err(io::Error::new(kind, message)),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl JournalSink for ScriptedSink {
    fn sync_data(&mut self) -> io::Result<()> {
        let mut state = self.0.borrow_mut();
        state.sync_calls += 1;
        match state.syncs.pop_front().unwrap_or(SyncAction::Success) {
            SyncAction::Success => Ok(()),
            SyncAction::Fail(kind, message) => Err(io::Error::new(kind, message)),
        }
    }
}

fn identity() -> FixtureIdentity {
    FixtureIdentity {
        run_id: "run-23".to_owned(),
        case: "journal-contract".to_owned(),
        unit: "jai-native-capture-71-23.service".to_owned(),
        root: "/tmp/native-capture-23".to_owned(),
        executable: "/tmp/jai-driver-test".to_owned(),
        entry: "native_capture_fixture_process".to_owned(),
    }
}

fn before_rescue() -> BeforeRescueReport {
    BeforeRescueReport {
        admission: HelperAdmission::NotRequested,
        observation: RunnerObservation::from_parts(
            CaseVerdict::Passed,
            ObservationOperation::Drop,
            "runner reported the selected case",
            None,
        ),
        authority: Some(ServiceAuthority {
            unit: identity().unit,
            unit_path: "/org/freedesktop/systemd1/unit/jai_2dnative_2dcapture_2d71_2d23_2eservice"
                .to_owned(),
            manager_owner: ":1.23".to_owned(),
            invocation_id: vec![0x23; 16],
            control_group: "/user.slice/jai-test.service".to_owned(),
            main_pid: 7001,
        }),
        cgroup_pids: vec![7001, 7002],
        cgroup_error: None,
    }
}

fn terminal_report() -> TerminalReport {
    TerminalReport {
        phase: FixturePhase::Terminal,
        failure: None,
        guardian_pid: 7001,
        runner: WaitResult::Reaped(Some(ObservedExit::Code(0))),
        helper: ChildSettlement::Absent,
        descendant: ChildSettlement::Absent,
        all_children: ChildSetResult::Echild,
        cgroup_pids: vec![7001],
        cgroup_error: None,
    }
}

fn valid_records() -> Vec<JournalRecord> {
    vec![
        JournalRecord::Started(identity()),
        JournalRecord::Phase(FixturePhase::RunnerStartup),
        JournalRecord::Phase(FixturePhase::HelperStartup),
        JournalRecord::Phase(FixturePhase::Running),
        JournalRecord::BeforeRescue(before_rescue()),
        JournalRecord::Phase(FixturePhase::Rescue),
        JournalRecord::Terminal(terminal_report()),
        JournalRecord::DeliveryFailed(FixtureFailure::new(
            FixturePhase::Terminal,
            FixtureFailureClass::Transport,
            "controller stream closed after terminal persistence",
        )),
    ]
}

fn framed_records(records: &[JournalRecord]) -> Vec<u8> {
    let mut bytes = Vec::new();
    for record in records {
        let frame = encode_journal_record(record).expect("encode selected journal record");
        bytes.extend(encode_frame(&frame).expect("frame selected journal record"));
    }
    bytes
}

fn open_cursor(journal: &ReportJournal) -> JournalCursor {
    match &journal.state {
        JournalWriteState::Open(cursor) => cursor.clone(),
        JournalWriteState::Failed { committed, .. } => committed.clone(),
    }
}

fn first_append_failure(journal: &ReportJournal) -> &JournalAppendFailure {
    match &journal.state {
        JournalWriteState::Open(_) => panic!("journal is not failed"),
        JournalWriteState::Failed { first, .. } => first,
    }
}

fn scripted_journal() -> (ReportJournal, ScriptedSink) {
    let sink = ScriptedSink::default();
    let journal = ReportJournal::with_sink(Box::new(sink.clone()));
    (journal, sink)
}

include!("journal/delivery.rs");

include!("journal/records.rs");
