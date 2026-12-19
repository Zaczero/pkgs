//! Private, independently contained native-capture fixtures owned by the
//! support crate's unit tests.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::num::NonZeroUsize;
use std::os::fd::AsFd;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use jai_test_support::TestRoot;
use rustix::event::{PollFd, PollFlags, Timespec, poll};
use rustix::process::{Pid, PidfdFlags, WaitId, WaitIdOptions, getpgid, pidfd_open, waitid};

use super::*;

#[path = "native_capture_fixture/controller.rs"]
mod controller;
#[path = "native_capture_fixture/diagnostics.rs"]
mod diagnostics;
#[path = "native_capture_fixture/guardian.rs"]
mod guardian;
#[path = "native_capture_fixture/manager.rs"]
mod manager;
#[path = "native_capture_fixture/settlement.rs"]
mod settlement;
pub use diagnostics::{ObservationDiagnostics, ProcessObservationError};
pub use manager::{ServiceSnapshot, ServiceTerminal};
pub use settlement::{
    ChildSettlement, DescendantAdmission, HelperAdmission, InstalledHelperAdmission,
    RunnerChildOwner,
};

const ROLE: &str = "JAI_NATIVE_CAPTURE_FIXTURE_ROLE";
const CASE: &str = "JAI_NATIVE_CAPTURE_FIXTURE_CASE";
const ROOT: &str = "JAI_NATIVE_CAPTURE_FIXTURE_ROOT";
const RUN_ID: &str = "JAI_NATIVE_CAPTURE_FIXTURE_RUN_ID";
const UNIT: &str = "JAI_NATIVE_CAPTURE_FIXTURE_UNIT";
const CONTROLLER_SOCKET: &str = "JAI_NATIVE_CAPTURE_FIXTURE_CONTROLLER_SOCKET";
const GUARDIAN_SOCKET: &str = "JAI_NATIVE_CAPTURE_FIXTURE_GUARDIAN_SOCKET";
const REPORT_FILE: &str = "JAI_NATIVE_CAPTURE_FIXTURE_REPORT";
const ENTRY: &str = "JAI_NATIVE_CAPTURE_FIXTURE_ENTRY";
const HELPER_MODE: &str = "JAI_NATIVE_CAPTURE_FIXTURE_HELPER_MODE";
const HELPER_READY_ACK: u8 = 14;
const CONTROLLER_ABORT: u8 = 15;
const JOURNAL_STARTED: u8 = 16;
const JOURNAL_PHASE: u8 = 17;
const JOURNAL_BEFORE_RESCUE: u8 = 18;
const JOURNAL_TERMINAL: u8 = 19;
const JOURNAL_DELIVERY_FAILED: u8 = 20;
const JOURNAL_HELPER_ADMISSION: u8 = 40;
const RUNNER_HELPER_SPAWN_BEGIN: u8 = 21;
const GUARDIAN_HELPER_SPAWN_BEGIN_ACK: u8 = 22;
const RUNNER_HELPER_INSTALLED: u8 = 23;
const GUARDIAN_HELPER_ENROLLED: u8 = 24;
const RUNNER_HELPER_NOT_SPAWNED: u8 = 25;
const GUARDIAN_HELPER_IDENTITY_START: u8 = 26;
const GUARDIAN_HELPER_METADATA_START: u8 = 27;
const HELPER_METADATA: u8 = 28;
const HELPER_START_FAILED: u8 = 29;
const HELPER_DESCENDANT_SPAWN_BEGIN: u8 = 30;
const GUARDIAN_DESCENDANT_SPAWN_ACK: u8 = 31;
const HELPER_DESCENDANT_NOT_SPAWNED: u8 = 32;
const HELPER_DESCENDANT_INSTALLED: u8 = 33;
const RUNNER_READY: u8 = 36;
const GUARDIAN_RUNNER_READY_ACK: u8 = 37;
const GUARDIAN_RUNNER_SETTLE: u8 = 38;
const GUARDIAN_HELPER_DESCENDANT_ENROLLED_ACK: u8 = 39;
const GUARDIAN_HELPER_NOT_SPAWNED_ACK: u8 = 41;
const JOURNAL_HELPER_ENROLLED: u8 = 42;
const JOURNAL_DESCENDANT_ENROLLED: u8 = 43;
const GUARDIAN_HELPER_ENROLLMENT_REJECTED: u8 = 44;
const GUARDIAN_HELPER_SPAWN_REJECTED: u8 = 45;
const MAX_FRAME_BYTES: usize = 2048;
const FIXTURE_PROTOCOL_VERSION: u8 = 1;
const FRAME_MAGIC: [u8; 4] = [b'N', b'C', b'H', b'0' + FIXTURE_PROTOCOL_VERSION];
const CONTROLLER_READY: Duration = Duration::from_secs(5);
const FIXTURE_DEADLINE: Duration = Duration::from_secs(20);

const GUARDIAN_READY: u8 = 1;
const ADMISSION: u8 = 2;
const RUNNER_HELLO: u8 = 3;
const AWAIT_HELPER: u8 = 4;
const HELPER_HELLO: u8 = 5;
const HELPER_READY: u8 = 6;
const RUNNER_OBSERVATION: u8 = 7;
const OBSERVATION_ACK: u8 = 8;
const GUARDIAN_FINISHED: u8 = 9;
const HELPER_STOP: u8 = 10;
static FIXTURE_SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub(super) const NAMED_CAPTURE_FAULTS: [NamedCaptureFault; 9] = [
    NamedCaptureFault {
        case: "reader-error",
        input: None,
        capture_fault: super::CaptureFault::OutputReaderError,
        expected_operation: ObservationOperation::Observe,
        expected_cause: ExpectedCaptureCause::Io(std::io::ErrorKind::Other),
    },
    NamedCaptureFault {
        case: "reader-panic",
        input: None,
        capture_fault: super::CaptureFault::OutputReaderPanic,
        expected_operation: ObservationOperation::Observe,
        expected_cause: ExpectedCaptureCause::WorkerPanicked,
    },
    NamedCaptureFault {
        case: "waiter-error",
        input: None,
        capture_fault: super::CaptureFault::ChildWaiterError,
        expected_operation: ObservationOperation::Observe,
        expected_cause: ExpectedCaptureCause::Io(std::io::ErrorKind::Other),
    },
    NamedCaptureFault {
        case: "waiter-panic",
        input: None,
        capture_fault: super::CaptureFault::ChildWaiterPanic,
        expected_operation: ObservationOperation::Observe,
        expected_cause: ExpectedCaptureCause::WorkerPanicked,
    },
    NamedCaptureFault {
        case: "input-writer-panic",
        input: Some(b"input"),
        capture_fault: super::CaptureFault::InputWriterPanic,
        expected_operation: ObservationOperation::Stdin,
        expected_cause: ExpectedCaptureCause::WorkerPanicked,
    },
    NamedCaptureFault {
        case: "stdout-reader-spawn-failure",
        input: None,
        capture_fault: super::CaptureFault::OutputReaderStdoutSpawn,
        expected_operation: ObservationOperation::Observe,
        expected_cause: ExpectedCaptureCause::Io(std::io::ErrorKind::Other),
    },
    NamedCaptureFault {
        case: "stderr-reader-after-stdout-spawn-failure",
        input: None,
        capture_fault: super::CaptureFault::OutputReaderStderrSpawn,
        expected_operation: ObservationOperation::Observe,
        expected_cause: ExpectedCaptureCause::Io(std::io::ErrorKind::Other),
    },
    NamedCaptureFault {
        case: "waiter-spawn-failure",
        input: None,
        capture_fault: super::CaptureFault::ChildWaiterSpawn,
        expected_operation: ObservationOperation::Observe,
        expected_cause: ExpectedCaptureCause::Io(std::io::ErrorKind::Other),
    },
    NamedCaptureFault {
        case: "input-writer-spawn-failure",
        input: Some(b"input"),
        capture_fault: super::CaptureFault::InputWriterSpawn,
        expected_operation: ObservationOperation::Stdin,
        expected_cause: ExpectedCaptureCause::Io(std::io::ErrorKind::Other),
    },
];

impl JournalSink for File {
    fn sync_data(&mut self) -> io::Result<()> {
        File::sync_data(self)
    }
}

const JOURNAL_PHASE_SEQUENCE: [FixturePhase; 4] = [
    FixturePhase::RunnerStartup,
    FixturePhase::HelperStartup,
    FixturePhase::Running,
    FixturePhase::Rescue,
];
// SpawnPending, helper enrollment, metadata, descendant install/enrollment, and startup failure.
const MAX_HELPER_ADMISSION_RECORDS: u8 = 6;
// Started, phases, helper-admission transitions, BeforeRescue, Terminal, optional DeliveryFailed.
const MAX_JOURNAL_RECORDS: u8 =
    1 + JOURNAL_PHASE_SEQUENCE.len() as u8 + MAX_HELPER_ADMISSION_RECORDS + 1 + 1 + 1;

pub fn run_controller(case: &str, entry: &str) -> Result<FixtureReport, String> {
    controller::run_controller(case, entry)
}

pub fn run_controller_failure_report(case: &str, entry: &str) -> Result<FixtureReport, String> {
    controller::run_controller_failure_report(case, entry)
}

#[cfg(test)]
#[path = "native_capture_fixture/tests/codec.rs"]
mod codec_tests;

#[cfg(test)]
#[path = "native_capture_fixture/tests/journal.rs"]
mod journal_tests;

#[cfg(test)]
#[path = "native_capture_fixture/tests/named_faults.rs"]
mod named_capture_fault_tests;

#[path = "native_capture_fixture/observation_codec.rs"]
mod observation_codec;
use observation_codec::{decode_observation, encode_observation};
#[path = "native_capture_fixture/process.rs"]
mod process;
#[path = "native_capture_fixture/runner.rs"]
mod runner;
use process::*;
#[path = "native_capture_fixture/helper.rs"]
mod helper;
#[path = "native_capture_fixture/journal.rs"]
mod journal;
#[path = "native_capture_fixture/observation.rs"]
pub(super) mod observation;

#[path = "native_capture_fixture/protocol.rs"]
mod protocol;

#[path = "native_capture_fixture/transport.rs"]
mod transport;
use helper::{
    decode_descendant_identity_envelope, decode_helper, decode_helper_enrollment_rejection,
    decode_helper_identity_envelope, decode_helper_spawn_rejection, decode_pids,
    decode_runner_settlement, decode_spawn_admission, encode_helper,
    encode_helper_identity_envelope, encode_pids, helper_identity_for_child, helper_main,
    stream_capability, stream_capability_from_stat,
};
pub(super) use journal::JournalRecord;
use journal::{
    GuardianCompletion, GuardianJournal, JournalAppendFailure, JournalCursor, JournalFailureStage,
    JournalOutcome, JournalProgress, JournalRecordKind, JournalSink, JournalState,
    JournalWriteState, ReportJournal, TerminalDelivery, TerminalUnavailableReason,
    append_delivery_failure, append_fixture_failure, append_terminal_record, runner_acknowledgment,
};
pub use observation::{
    Availability, BeforeRescueReport, CaseVerdict, ChildObservation, ChildSetResult,
    FixtureFailure, FixtureFailureClass, FixturePhase, FixtureReport, HelperIdentity, HelperInfo,
    HelperMetadata, HelperMode, ObservationOperation, ObservedExit, ProcessIdentity,
    RunnerObservation, ServiceAuthority, StreamCapabilities, StreamCapability, TerminalReport,
    WaitResult,
};
use observation::{ControllerLink, ServiceSpec, journal_admission_records};
pub(super) use observation::{
    ExpectedCaptureCause, FixtureIdentity, NamedCaptureFault, fixture_helper_info,
    named_capture_fault, named_capture_fault_matches, named_capture_observation_matches,
};
use process::CgroupProcessError;
use protocol::{
    Decoder, Encoder, Frame, decode_failure, decode_guardian_completion, decode_journal,
    decode_journal_for_identity, decode_journal_record, decode_optional_authority,
    decode_optional_failure, encode_completion_payload, encode_failure, encode_journal_outcome,
    encode_journal_record, encode_optional_authority, encode_optional_failure, failure_class_code,
    fixture_phase_code, next_journal_state, prepare_completion_delivery, prepare_completion_frame,
    validate_journal_outcome, validate_journal_phase,
};
pub use runner::RunnerContext;
pub(super) use runner::process_entry;
use transport::{
    TransferProgress, TransferStep, accept_deadline, decode_encoded_frames, encode_frame,
    ensure_deadline, poll_ready, poll_timeout_millis, read_frame, wait_fd, write_exact_deadline,
    write_frame,
};
