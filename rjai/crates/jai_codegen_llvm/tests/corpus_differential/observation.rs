//! Oracle observations and candidates: outcome wire format, observation classes,
//! ranking, selection, and the differential status.

use std::path::PathBuf;

use jai_jir::SignatureId;

use super::file_sample::syntax_has_differential_entry;
use super::synthesis::{BACKING_SLAB, RegionPlan, ScalarKind, SynthArg};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum NativeFaultKind {
    Exit(i32),
    Signal(i32),
    UnknownStatus,
    Timeout,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum BackendFaultKind {
    // VM faults can carry source-backed diagnostics and execution wait inputs.
    // The differential report needs the rendered kind, not those products.
    Vm(String),
    Native(NativeFaultKind),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct FaultDetails {
    pub(super) kind: BackendFaultKind,
    pub(super) message: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum VmOutcome {
    Value(Vec<u8>),
    Normal,
    Fault,
    Timeout,
}

/// Full oracle observation: scalar/void return *and* final contents of every
/// harness-owned region the procedure could have written through.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct DiffResult {
    pub(super) outcome: VmOutcome,
    pub(super) storage: Vec<Vec<u8>>,
    pub(super) fault: Option<FaultDetails>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum NativeReturn {
    Void,
    Scalar(ScalarKind),
    /// `{data, count}` return: oracle compares `count` then `min(count, BACKING_SLAB)`
    /// content bytes (native dumps through the returned data pointer; VM uses
    /// `Value::String` bytes). Caps content so a wild count cannot hang the dump.
    String,
}

#[derive(Clone, Debug)]
pub(super) struct Candidate {
    pub(super) identity: String,
    pub(super) index: usize,
    pub(super) path: PathBuf,
    pub(super) name: String,
    pub(super) signature: SignatureId,
    pub(super) program: Option<std::sync::Arc<jai_jir::CertifiedJirProgram>>,
    pub(super) return_kind: NativeReturn,
    pub(super) arguments: Vec<SynthArg>,
    pub(super) regions: Vec<RegionPlan>,
    pub(super) result: DiffResult,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum ObservationClass {
    ReturnValue,
    StorageChanged,
    StorageObservedUnchanged,
    Unobservable,
    VmFault,
    VmTimeout,
}

impl ObservationClass {
    fn rank(self) -> u8 {
        match self {
            Self::ReturnValue => 0,
            Self::StorageChanged => 1,
            Self::StorageObservedUnchanged => 2,
            Self::Unobservable => 3,
            Self::VmFault => 4,
            Self::VmTimeout => 5,
        }
    }

    pub(super) fn is_observable(self) -> bool {
        matches!(
            self,
            Self::ReturnValue | Self::StorageChanged | Self::StorageObservedUnchanged
        )
    }

    pub(super) fn label(self) -> &'static str {
        match self {
            Self::ReturnValue => "return_value",
            Self::StorageChanged => "storage_changed",
            Self::StorageObservedUnchanged => "storage_observed_unchanged",
            Self::Unobservable => "unobservable",
            Self::VmFault => "vm_fault",
            Self::VmTimeout => "vm_timeout",
        }
    }
}

pub(super) fn differential_status(
    observable_compared: usize,
    disagreements: usize,
) -> &'static str {
    if observable_compared == 0 {
        "NO_OBSERVABLE_OUTCOME"
    } else if disagreements == 0 {
        "PASS"
    } else {
        "DISAGREEMENT"
    }
}

/// Wire format for string returns: little-endian u64 count, then `min(count, BACKING_SLAB)` content bytes.
pub(super) fn string_return_bytes(bytes: &[u8]) -> Vec<u8> {
    let count = bytes.len() as u64;
    let take = bytes.len().min(BACKING_SLAB);
    let mut out = Vec::with_capacity(8 + take);
    out.extend_from_slice(&count.to_le_bytes());
    out.extend_from_slice(&bytes[..take]);
    out
}

pub(super) fn format_result(result: &DiffResult) -> String {
    let outcome = match &result.outcome {
        VmOutcome::Value(bytes) => format!("Value({:02x?})", bytes),
        other => format!("{other:?}"),
    };
    if result.storage.is_empty() {
        outcome
    } else {
        let storage = result
            .storage
            .iter()
            .enumerate()
            .map(|(index, bytes)| format!("r{index}={:02x?}", bytes))
            .collect::<Vec<_>>()
            .join(" ");
        format!("{outcome} storage=[{storage}]")
    }
}

pub(super) fn format_fault(fault: Option<&FaultDetails>) -> String {
    fault.map_or_else(
        || "none".into(),
        |fault| {
            let kind = match &fault.kind {
                BackendFaultKind::Vm(kind) => format!("Vm({kind})"),
                BackendFaultKind::Native(kind) => format!("Native({kind:?})"),
            };
            format!("kind={kind} message={:?}", fault.message)
        },
    )
}

fn arg_kind_rank(arg: &SynthArg) -> u8 {
    match arg {
        SynthArg::Pointer { .. } => 0,
        SynthArg::ArrayView { .. } => 1,
        SynthArg::String { .. } => 2,
        SynthArg::Scalar(_) => 3,
    }
}

pub(super) fn storage_mutated(regions: &[RegionPlan], storage: &[Vec<u8>]) -> bool {
    storage
        .iter()
        .zip(regions.iter())
        .any(|(final_bytes, region)| final_bytes.as_slice() != region.initial.as_slice())
}

pub(super) fn storage_observed(candidate: &Candidate) -> bool {
    matches!(
        candidate.result.outcome,
        VmOutcome::Value(_) | VmOutcome::Normal
    ) && !candidate.regions.is_empty()
        && candidate.result.storage.len() == candidate.regions.len()
}

pub(super) fn observation_class(candidate: &Candidate) -> ObservationClass {
    match candidate.result.outcome {
        VmOutcome::Value(_) => ObservationClass::ReturnValue,
        VmOutcome::Normal if storage_observed(candidate) => {
            if storage_mutated(&candidate.regions, &candidate.result.storage) {
                ObservationClass::StorageChanged
            } else {
                ObservationClass::StorageObservedUnchanged
            }
        },
        VmOutcome::Normal => ObservationClass::Unobservable,
        VmOutcome::Fault => ObservationClass::VmFault,
        VmOutcome::Timeout => ObservationClass::VmTimeout,
    }
}

fn candidate_rank(candidate: &Candidate) -> (u8, u8, u8, u8, u8, u8) {
    // Prefer successful runs over Fault/Timeout so a clamped to_string witness
    // outranks a still-faulting edge case when filling the sample bound.
    let success = match candidate.result.outcome {
        VmOutcome::Value(_) | VmOutcome::Normal => 0,
        VmOutcome::Fault | VmOutcome::Timeout => 1,
    };
    let storage_live = if candidate.regions.is_empty() {
        2
    } else if storage_mutated(&candidate.regions, &candidate.result.storage) {
        0 // prefer procedures that actually mutated harness storage
    } else {
        1 // still prefer any harness-owned region over pure scalar
    };
    let value = match &candidate.return_kind {
        NativeReturn::Scalar(_) | NativeReturn::String => match &candidate.result.outcome {
            VmOutcome::Value(bytes) if bytes.iter().any(|byte| *byte != 0) => 0,
            VmOutcome::Value(_) => 1,
            _ => 2,
        },
        NativeReturn::Void => 3,
    };
    let with_args = if candidate.arguments.is_empty() { 1 } else { 0 };
    let best_arg = candidate
        .arguments
        .iter()
        .map(arg_kind_rank)
        .min()
        .unwrap_or(4);
    (
        observation_class(candidate).rank(),
        success,
        storage_live,
        best_arg,
        with_args,
        value,
    )
}

fn candidate_order(left: &Candidate, right: &Candidate) -> std::cmp::Ordering {
    candidate_rank(left)
        .cmp(&candidate_rank(right))
        .then_with(|| left.path.cmp(&right.path))
        .then_with(|| left.name.cmp(&right.name))
        .then_with(|| left.signature.cmp(&right.signature))
}

pub(super) fn select_candidates(mut candidates: Vec<Candidate>, bound: usize) -> Vec<Candidate> {
    candidates.sort_by(candidate_order);
    candidates.into_iter().take(bound).collect()
}

fn synthetic_candidate(
    index: usize,
    return_kind: NativeReturn,
    outcome: VmOutcome,
    regions: Vec<RegionPlan>,
    storage: Vec<Vec<u8>>,
) -> Candidate {
    Candidate {
        identity: super::completion::procedure_identity("synthetic", index as u32),
        index,
        path: PathBuf::from(format!("synthetic-{index}.jai")),
        name: format!("synthetic_{index}"),
        signature: SignatureId(index as u32),
        program: None,
        return_kind,
        arguments: Vec::new(),
        regions,
        result: DiffResult {
            outcome,
            storage,
            fault: None,
        },
    }
}

#[test]
fn observation_classifier_keeps_zero_empty_and_storage_observations_live() {
    let scalar_kind = ScalarKind::Integer {
        width: 1,
        signed: false,
    };
    let zero = synthetic_candidate(
        1,
        NativeReturn::Scalar(scalar_kind),
        VmOutcome::Value(vec![0]),
        Vec::new(),
        Vec::new(),
    );
    assert_eq!(observation_class(&zero), ObservationClass::ReturnValue);
    assert!(observation_class(&zero).is_observable());

    let empty_string = synthetic_candidate(
        2,
        NativeReturn::String,
        VmOutcome::Value(string_return_bytes(&[])),
        Vec::new(),
        Vec::new(),
    );
    assert_eq!(
        observation_class(&empty_string),
        ObservationClass::ReturnValue
    );
    assert!(observation_class(&empty_string).is_observable());

    let unchanged = synthetic_candidate(
        3,
        NativeReturn::Void,
        VmOutcome::Normal,
        vec![RegionPlan {
            initial: vec![0xA5, 0x5A],
        }],
        vec![vec![0xA5, 0x5A]],
    );
    assert_eq!(
        observation_class(&unchanged),
        ObservationClass::StorageObservedUnchanged
    );
    assert!(observation_class(&unchanged).is_observable());
    assert!(!storage_mutated(
        &unchanged.regions,
        &unchanged.result.storage
    ));

    let changed = synthetic_candidate(
        4,
        NativeReturn::Void,
        VmOutcome::Normal,
        vec![RegionPlan {
            initial: vec![0xA5, 0x5A],
        }],
        vec![vec![0xA5, 0x00]],
    );
    assert_eq!(
        observation_class(&changed),
        ObservationClass::StorageChanged
    );
    assert!(observation_class(&changed).is_observable());
    assert!(storage_mutated(&changed.regions, &changed.result.storage));

    let unobservable = synthetic_candidate(
        5,
        NativeReturn::Void,
        VmOutcome::Normal,
        Vec::new(),
        Vec::new(),
    );
    assert_eq!(
        observation_class(&unobservable),
        ObservationClass::Unobservable
    );
    assert!(!observation_class(&unobservable).is_observable());

    let fault = synthetic_candidate(
        6,
        NativeReturn::Void,
        VmOutcome::Fault,
        Vec::new(),
        Vec::new(),
    );
    assert_eq!(observation_class(&fault), ObservationClass::VmFault);
    assert!(!observation_class(&fault).is_observable());
    let timeout = synthetic_candidate(
        7,
        NativeReturn::Void,
        VmOutcome::Timeout,
        Vec::new(),
        Vec::new(),
    );
    assert_eq!(observation_class(&timeout), ObservationClass::VmTimeout);
    assert!(!observation_class(&timeout).is_observable());
}

#[test]
fn observable_candidates_are_selected_before_execution_only_candidates_deterministically() {
    let candidates = vec![
        synthetic_candidate(
            10,
            NativeReturn::Void,
            VmOutcome::Normal,
            Vec::new(),
            Vec::new(),
        ),
        synthetic_candidate(
            11,
            NativeReturn::Scalar(ScalarKind::Integer {
                width: 1,
                signed: false,
            }),
            VmOutcome::Value(vec![0]),
            Vec::new(),
            Vec::new(),
        ),
        synthetic_candidate(
            12,
            NativeReturn::Void,
            VmOutcome::Normal,
            vec![RegionPlan { initial: vec![1] }],
            vec![vec![2]],
        ),
        synthetic_candidate(
            13,
            NativeReturn::String,
            VmOutcome::Value(string_return_bytes(&[])),
            Vec::new(),
            Vec::new(),
        ),
    ];
    let selected = select_candidates(candidates.clone(), 2);
    let reversed = select_candidates(candidates.into_iter().rev().collect(), 2);
    let selected_ids = selected
        .iter()
        .map(|candidate| candidate.index)
        .collect::<Vec<_>>();
    assert_eq!(
        selected_ids,
        vec![11, 13],
        "return observations must outrank void execution-only candidates"
    );
    assert_eq!(
        selected_ids,
        reversed
            .iter()
            .map(|candidate| candidate.index)
            .collect::<Vec<_>>()
    );
}

#[test]
fn no_observable_outcome_is_a_failure_status() {
    assert_eq!(differential_status(0, 0), "NO_OBSERVABLE_OUTCOME");
    assert_eq!(differential_status(0, 1), "NO_OBSERVABLE_OUTCOME");
    assert_eq!(differential_status(1, 0), "PASS");
    assert_eq!(differential_status(1, 1), "DISAGREEMENT");
    let source = br##"
// #no_context #c_call return
marker :: "#no_context #c_call return";
contextful :: (callback: () #no_context) -> s32 { return 1; }
"##;
    assert!(
        !syntax_has_differential_entry(source),
        "only comment, string, and nested type directives must not select a file"
    );
    let prefixed = b"#no_context\nprefixed :: () -> s32 { return 7; }";
    assert!(
        syntax_has_differential_entry(prefixed),
        "a parser-owned prefix directive on a procedure must select the file"
    );
}

#[test]
fn all_void_argumentless_storage_free_sample_keeps_no_observable_failure() {
    let selected = select_candidates(
        (0..4)
            .map(|index| {
                synthetic_candidate(
                    index,
                    NativeReturn::Void,
                    VmOutcome::Normal,
                    Vec::new(),
                    Vec::new(),
                )
            })
            .collect(),
        4,
    );
    assert_eq!(selected.len(), 4);
    assert!(selected.iter().all(|candidate| {
        candidate.arguments.is_empty()
            && candidate.regions.is_empty()
            && matches!(candidate.return_kind, NativeReturn::Void)
            && matches!(candidate.result.outcome, VmOutcome::Normal)
    }));
    let observable_compared = selected
        .iter()
        .filter(|candidate| observation_class(candidate).is_observable())
        .count();
    assert_eq!(observable_compared, 0);
    assert_eq!(
        differential_status(observable_compared, 0),
        "NO_OBSERVABLE_OUTCOME",
        "a genuinely void, argument-less, storage-free sample must remain a failure"
    );
}
