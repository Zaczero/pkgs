use std::num::NonZeroUsize;
use std::os::unix::process::ExitStatusExt;
use std::process::ExitStatus;

use rustix::process::Pid;

use super::capture_custody::{
    CaptureRecord, ChildSlot, ConsumedWait, DescendantSlot, DrainEnd, GroupExit,
    PrivateChildEvidence, ReceiptSnapshot, Teardown,
};
use super::*;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RunnerChildOwner {
    NativeChild,
    RawControl,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ChildSettlement {
    Absent,
    Unavailable(String),
    Unsettled(Availability),
    RunnerConsumed(ConsumedWait),
    GuardianConsumed(GroupExit),
    Failed(String),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DescendantAdmission {
    NotPermitted,
    Installing,
    Absent,
    Installed(ProcessIdentity),
}

impl DescendantAdmission {
    pub fn installed_identity(self) -> Option<ProcessIdentity> {
        match self {
            Self::Installed(identity) => Some(identity),
            Self::NotPermitted | Self::Installing | Self::Absent => None,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct InstalledHelperAdmission {
    pub identity: HelperIdentity,
    pub owner: RunnerChildOwner,
    pub descendant: DescendantAdmission,
    pub metadata: Option<HelperMetadata>,
    pub startup_failure: Option<super::FixtureFailure>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HelperAdmission {
    NotRequested,
    SpawnPending {
        mode: HelperMode,
        owner: RunnerChildOwner,
    },
    NotSpawned {
        mode: HelperMode,
        owner: RunnerChildOwner,
        failure: super::FixtureFailure,
    },
    Installed(InstalledHelperAdmission),
}

impl ChildSettlement {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RunnerSettlement {
    pub helper: ConsumedWait,
    pub descendant: Option<ConsumedWait>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ReceiptMemberProjection {
    Absent,
    Pending(u32),
    Consumed(ConsumedWait),
    Installing,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct CaptureReceiptProjection {
    pub helper: ReceiptMemberProjection,
    pub descendant: ReceiptMemberProjection,
}

#[path = "settlement/admission.rs"]
pub(super) mod admission;
#[path = "settlement/codec.rs"]
pub(super) mod codec;
#[path = "settlement/tests.rs"]
#[cfg(test)]
mod tests;
pub(super) use admission::{
    decode_helper_admission, decode_helper_identity, decode_helper_info, decode_helper_metadata,
    decode_installed_helper_admission, decode_process_identity, encode_helper_admission,
    encode_helper_identity, encode_helper_info, encode_helper_metadata,
    encode_installed_helper_admission, encode_process_identity, runner_child_owner_code,
    runner_child_owner_from_code, validate_admission_transition,
};
use admission::{decode_stream_capability, encode_stream_capability};
pub(super) use codec::{decode, encode};
#[path = "settlement/receipt.rs"]
pub(super) mod receipt;
pub(super) use receipt::{
    admit_runner, classify_terminal_settlement, guardian_consumed, project_capture_receipt,
    runner_receipt, validate_metadata, validate_observation, validate_startup_admission_prefix,
    validate_terminal,
};
use receipt::{validate_installed_admission, validate_wait};
