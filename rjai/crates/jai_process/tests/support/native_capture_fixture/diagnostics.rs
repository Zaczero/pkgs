use std::num::NonZeroUsize;
use std::os::unix::process::ExitStatusExt;
use std::process::ExitStatus;
use std::sync::Arc;

use rustix::process::Pid;

use super::capture_custody::{
    CaptureRecord, ChildSlot, ConsumedWait, CustodyFault, DescendantSlot, DrainEnd, GroupExit,
    PrivateChildEvidence, ReceiptSnapshot, Teardown,
};
use super::{
    Decoder, DescendantAdmission, Encoder, HelperAdmission, HelperIdentity, HelperMetadata,
    InstalledHelperAdmission, ProcessIdentity, StreamCapabilities, StreamCapability,
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ProcessObservationError {
    InvalidPid,
    PidfdOpen(i32),
    Poll(i32),
    UnexpectedReadiness(u16),
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ObservationDiagnostics {
    pub custody: Option<ReceiptSnapshot>,
    pub descendant_error: Option<ProcessObservationError>,
    pub private_evidence: Vec<PrivateChildEvidence>,
    pub startup_failure: Option<super::FixtureFailure>,
}

pub(super) fn validate_identity(
    diagnostics: &ObservationDiagnostics,
    run_id: &str,
    admission: &super::HelperAdmission,
) -> Result<(), String> {
    let Some(snapshot) = &diagnostics.custody else {
        return Ok(());
    };
    if snapshot.run_id.as_ref() != run_id {
        return Err("capture receipt belongs to a different run".to_owned());
    }
    match (&snapshot.record, admission) {
        (CaptureRecord::NotSpawned, _) => Ok(()),
        (
            CaptureRecord::Owned { .. },
            super::HelperAdmission::SpawnPending {
                owner: super::RunnerChildOwner::NativeChild,
                ..
            },
        ) => Ok(()),
        (CaptureRecord::Owned { .. }, super::HelperAdmission::Installed(installed))
            if installed.owner == super::RunnerChildOwner::NativeChild =>
        {
            super::settlement::project_capture_receipt(snapshot, run_id, installed).map(|_| ())
        },
        (CaptureRecord::Owned { .. }, super::HelperAdmission::Installed(installed))
            if installed.owner == super::RunnerChildOwner::RawControl =>
        {
            Err("raw-control helper cannot have a NativeChild custody record".to_owned())
        },
        (CaptureRecord::Owned { .. }, _) => {
            Err("capture receipt has no authenticated helper enrollment".to_owned())
        },
    }
}

fn encode_slot(encoder: &mut Encoder, slot: ChildSlot) {
    match slot {
        ChildSlot::Pending(pid) => {
            encoder.byte(0);
            encoder.u32(pid);
        },
        ChildSlot::Consumed(ConsumedWait::DirectChild { pid, status }) => {
            encoder.byte(1);
            encoder.u32(pid);
            encoder.i32(status.into_raw());
        },
        ChildSlot::Consumed(ConsumedWait::GroupExit(exit)) => {
            encoder.byte(2);
            encoder.u32(exit.pid);
            encoder.i32(exit.code);
            encoder.i32(exit.status);
        },
    }
}

fn decode_pid(decoder: &mut Decoder<'_>) -> Result<u32, String> {
    let pid = decoder.u32()?;
    if pid == 0 || pid > i32::MAX as u32 {
        return Err("capture receipt contains an invalid PID".to_owned());
    }
    Ok(pid)
}

fn decode_slot(decoder: &mut Decoder<'_>) -> Result<ChildSlot, String> {
    let tag = decoder.byte()?;
    let pid = decode_pid(decoder)?;
    match tag {
        0 => Ok(ChildSlot::Pending(pid)),
        1 => {
            let status = ExitStatus::from_raw(decoder.i32()?);
            if status.code().is_none() && status.signal().is_none() {
                return Err("capture receipt direct status is not a terminal exit".to_owned());
            }
            Ok(ChildSlot::Consumed(ConsumedWait::DirectChild {
                pid,
                status,
            }))
        },
        2 => {
            let exit = GroupExit {
                pid,
                code: decoder.i32()?,
                status: decoder.i32()?,
            };
            if !exit.valid() {
                return Err("capture receipt contains an invalid group exit status".to_owned());
            }
            Ok(ChildSlot::Consumed(ConsumedWait::GroupExit(exit)))
        },
        _ => Err("capture receipt contains an invalid child-slot tag".to_owned()),
    }
}

fn encode_fault(encoder: &mut Encoder, fault: CustodyFault) {
    encoder.byte(match fault {
        CustodyFault::MemberMismatch => 0,
        CustodyFault::DuplicateReceipt => 1,
        CustodyFault::LateEnrollment => 2,
        CustodyFault::MissingEnrollment => 3,
        CustodyFault::PoisonedRetention => 4,
        CustodyFault::InvalidGroupExit { .. } => 5,
        CustodyFault::InvalidDescendantTransition => 6,
        CustodyFault::UnexpectedMember => 7,
        CustodyFault::EvidenceUnavailable => 8,
    });
    if let CustodyFault::InvalidGroupExit { pid, code, status } = fault {
        encoder.i32(pid);
        encoder.i32(code);
        encoder.i32(status);
    }
}

fn decode_fault(decoder: &mut Decoder<'_>) -> Result<CustodyFault, String> {
    match decoder.byte()? {
        0 => Ok(CustodyFault::MemberMismatch),
        1 => Ok(CustodyFault::DuplicateReceipt),
        2 => Ok(CustodyFault::LateEnrollment),
        3 => Ok(CustodyFault::MissingEnrollment),
        4 => Ok(CustodyFault::PoisonedRetention),
        5 => Ok(CustodyFault::InvalidGroupExit {
            pid: decoder.i32()?,
            code: decoder.i32()?,
            status: decoder.i32()?,
        }),
        6 => Ok(CustodyFault::InvalidDescendantTransition),
        7 => Ok(CustodyFault::UnexpectedMember),
        8 => Ok(CustodyFault::EvidenceUnavailable),
        _ => Err("capture receipt contains an invalid retention-fault tag".to_owned()),
    }
}

pub(super) fn encode(
    encoder: &mut Encoder,
    diagnostics: &ObservationDiagnostics,
) -> Result<(), String> {
    encoder.byte(u8::from(diagnostics.custody.is_some()));
    if let Some(snapshot) = &diagnostics.custody {
        encoder.string(&snapshot.run_id)?;
        match snapshot.record {
            CaptureRecord::NotSpawned => encoder.byte(0),
            CaptureRecord::Owned {
                helper,
                descendant,
                teardown,
                fault,
            } => {
                encoder.byte(1);
                encode_slot(encoder, helper);
                match descendant {
                    DescendantSlot::NotPermitted => encoder.byte(0),
                    DescendantSlot::Installing => encoder.byte(1),
                    DescendantSlot::Absent => encoder.byte(2),
                    DescendantSlot::Registered(slot) => {
                        encoder.byte(3);
                        encode_slot(encoder, slot);
                    },
                }
                match teardown {
                    Teardown::NotStarted => encoder.byte(0),
                    Teardown::InProgress => encoder.byte(1),
                    Teardown::Finished(DrainEnd::Echild) => encoder.byte(2),
                    Teardown::Finished(DrainEnd::WaitError(errno)) => {
                        encoder.byte(3);
                        encoder.i32(errno);
                    },
                    Teardown::Finished(DrainEnd::UnexpectedNoStatus) => encoder.byte(4),
                    Teardown::Finished(DrainEnd::EvidenceUnavailable) => encoder.byte(5),
                }
                encoder.byte(u8::from(fault.is_some()));
                if let Some(fault) = fault {
                    encode_fault(encoder, fault);
                }
            },
        }
    }
    encoder.byte(u8::from(diagnostics.descendant_error.is_some()));
    if let Some(error) = diagnostics.descendant_error {
        match error {
            ProcessObservationError::InvalidPid => encoder.byte(0),
            ProcessObservationError::PidfdOpen(errno) => {
                encoder.byte(1);
                encoder.i32(errno);
            },
            ProcessObservationError::Poll(errno) => {
                encoder.byte(2);
                encoder.i32(errno);
            },
            ProcessObservationError::UnexpectedReadiness(bits) => {
                encoder.byte(3);
                encoder.i32(i32::from(bits));
            },
        }
    }
    encode_private_evidence(encoder, &diagnostics.private_evidence)?;
    super::encode_optional_failure(encoder, diagnostics.startup_failure.as_ref())
}

pub(super) fn decode(decoder: &mut Decoder<'_>) -> Result<ObservationDiagnostics, String> {
    let custody = if decoder.boolean()? {
        let run_id = Arc::from(decoder.string()?);
        let record = match decoder.byte()? {
            0 => CaptureRecord::NotSpawned,
            1 => {
                let helper = decode_slot(decoder)?;
                let descendant = match decoder.byte()? {
                    0 => DescendantSlot::NotPermitted,
                    1 => DescendantSlot::Installing,
                    2 => DescendantSlot::Absent,
                    3 => DescendantSlot::Registered(decode_slot(decoder)?),
                    _ => {
                        return Err("capture receipt contains an invalid enrollment tag".to_owned());
                    },
                };
                if let DescendantSlot::Registered(slot) = descendant
                    && helper.pid() == slot.pid()
                {
                    return Err("capture receipt repeats helper PID as descendant".to_owned());
                }
                let teardown = match decoder.byte()? {
                    0 => Teardown::NotStarted,
                    1 => Teardown::InProgress,
                    2 => Teardown::Finished(DrainEnd::Echild),
                    3 => Teardown::Finished(DrainEnd::WaitError(decoder.i32()?)),
                    4 => Teardown::Finished(DrainEnd::UnexpectedNoStatus),
                    5 => Teardown::Finished(DrainEnd::EvidenceUnavailable),
                    _ => return Err("capture receipt contains an invalid teardown tag".to_owned()),
                };
                let fault = if decoder.boolean()? {
                    Some(decode_fault(decoder)?)
                } else {
                    None
                };
                CaptureRecord::Owned {
                    helper,
                    descendant,
                    teardown,
                    fault,
                }
            },
            _ => return Err("capture receipt contains an invalid record tag".to_owned()),
        };
        Some(ReceiptSnapshot { run_id, record })
    } else {
        None
    };
    let descendant_error = if decoder.boolean()? {
        Some(match decoder.byte()? {
            0 => ProcessObservationError::InvalidPid,
            1 => ProcessObservationError::PidfdOpen(decoder.i32()?),
            2 => ProcessObservationError::Poll(decoder.i32()?),
            3 => ProcessObservationError::UnexpectedReadiness(
                u16::try_from(decoder.i32()?).map_err(|_| "invalid capture poll readiness bits")?,
            ),
            _ => return Err("capture receipt contains an invalid process-error tag".to_owned()),
        })
    } else {
        None
    };
    Ok(ObservationDiagnostics {
        custody,
        descendant_error,
        private_evidence: decode_private_evidence(decoder)?,
        startup_failure: super::decode_optional_failure(decoder)?,
    })
}

pub(super) fn encode_private_evidence(
    encoder: &mut Encoder,
    evidence: &[PrivateChildEvidence],
) -> Result<(), String> {
    encoder.u32(u32::try_from(evidence.len()).map_err(|_| "too much private child evidence")?);
    for entry in evidence {
        match *entry {
            PrivateChildEvidence::NotSpawned => encoder.byte(0),
            PrivateChildEvidence::RunnerWait(wait) => {
                encoder.byte(1);
                encode_slot(encoder, ChildSlot::Consumed(wait));
            },
            PrivateChildEvidence::GuardianWait(exit) => {
                encoder.byte(2);
                encode_slot(encoder, ChildSlot::Consumed(ConsumedWait::GroupExit(exit)));
            },
        }
    }
    Ok(())
}

pub(super) fn decode_private_evidence(
    decoder: &mut Decoder<'_>,
) -> Result<Vec<PrivateChildEvidence>, String> {
    let count = decoder.u32()? as usize;
    if count > decoder.bytes.len() - decoder.cursor {
        return Err("truncated private child evidence".to_owned());
    }
    let mut evidence = Vec::new();
    evidence
        .try_reserve(count)
        .map_err(|error| format!("reserve private child evidence: {error}"))?;
    for _ in 0..count {
        evidence.push(match decoder.byte()? {
            0 => PrivateChildEvidence::NotSpawned,
            1 => match decode_slot(decoder)? {
                ChildSlot::Consumed(wait) => PrivateChildEvidence::RunnerWait(wait),
                ChildSlot::Pending(_) => return Err("private wait evidence is not consumed".into()),
            },
            2 => match decode_slot(decoder)? {
                ChildSlot::Consumed(ConsumedWait::GroupExit(exit)) => {
                    PrivateChildEvidence::GuardianWait(exit)
                },
                _ => return Err("private guardian evidence is not a group wait".into()),
            },
            _ => return Err("invalid private child evidence tag".into()),
        });
    }
    Ok(evidence)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn model() -> ObservationDiagnostics {
        ObservationDiagnostics {
            custody: Some(ReceiptSnapshot {
                run_id: Arc::from("model-run-31"),
                record: CaptureRecord::Owned {
                    helper: ChildSlot::Consumed(ConsumedWait::DirectChild {
                        pid: 3101,
                        status: ExitStatus::from_raw(37 << 8),
                    }),
                    descendant: DescendantSlot::Registered(ChildSlot::Consumed(
                        ConsumedWait::GroupExit(GroupExit {
                            pid: 3102,
                            code: 2,
                            status: 9,
                        }),
                    )),
                    teardown: Teardown::Finished(DrainEnd::Echild),
                    fault: None,
                },
            }),
            descendant_error: Some(ProcessObservationError::PidfdOpen(3)),
            private_evidence: Vec::new(),
            startup_failure: None,
        }
    }

    #[test]
    fn diagnostic_codec_retains_distinct_member_status_and_original_errno() {
        let expected = model();
        let mut encoder = Encoder::default();
        encode(&mut encoder, &expected).unwrap();
        let mut decoder = Decoder::new(&encoder.0);
        assert_eq!(decode(&mut decoder).unwrap(), expected);
        decoder.finish().unwrap();
    }

    #[test]
    fn every_diagnostic_truncation_rejects_before_full_field_consumption() {
        let mut encoder = Encoder::default();
        encode(&mut encoder, &model()).unwrap();
        for end in 0..encoder.0.len() {
            let mut decoder = Decoder::new(&encoder.0[..end]);
            assert_eq!(
                decode(&mut decoder).unwrap_err(),
                "truncated fixture frame",
                "prefix {end}"
            );
        }
    }

    #[test]
    fn diagnostic_identity_rejects_wrong_run_helper_and_descendant_specifically() {
        let diagnostics = model();
        let admission = HelperAdmission::Installed(InstalledHelperAdmission {
            identity: HelperIdentity {
                process: ProcessIdentity {
                    pid: Pid::from_raw(3101).unwrap(),
                    pgid: Pid::from_raw(3101).unwrap(),
                },
                mode: super::super::HelperMode::WaitWithDescendant,
            },
            owner: super::super::RunnerChildOwner::NativeChild,
            descendant: DescendantAdmission::Installed(ProcessIdentity {
                pid: Pid::from_raw(3102).unwrap(),
                pgid: Pid::from_raw(3101).unwrap(),
            }),
            metadata: Some(HelperMetadata {
                streams: StreamCapabilities {
                    stdin: StreamCapability::Pipe(NonZeroUsize::new(4096).unwrap()),
                    stdout: StreamCapability::Pipe(NonZeroUsize::new(8192).unwrap()),
                    stderr: StreamCapability::Pipe(NonZeroUsize::new(4096).unwrap()),
                },
                stdin_pipe_released: false,
            }),
            startup_failure: None,
        });
        validate_identity(&diagnostics, "model-run-31", &admission).unwrap();
        assert_eq!(
            validate_identity(&diagnostics, "model-run-31", &HelperAdmission::NotRequested,)
                .unwrap_err(),
            "capture receipt has no authenticated helper enrollment"
        );
        assert_eq!(
            validate_identity(&diagnostics, "other-run", &admission).unwrap_err(),
            "capture receipt belongs to a different run"
        );
        let mut wrong = admission.clone();
        let HelperAdmission::Installed(installed) = &mut wrong else {
            unreachable!()
        };
        installed.identity.process.pid = Pid::from_raw(3999).unwrap();
        assert_eq!(
            validate_identity(&diagnostics, "model-run-31", &wrong).unwrap_err(),
            "runner settlement helper differs from authenticated admission"
        );
        wrong = admission;
        let HelperAdmission::Installed(installed) = &mut wrong else {
            unreachable!()
        };
        installed.descendant = DescendantAdmission::Installed(ProcessIdentity {
            pid: Pid::from_raw(3998).unwrap(),
            pgid: Pid::from_raw(3101).unwrap(),
        });
        assert_eq!(
            validate_identity(&diagnostics, "model-run-31", &wrong).unwrap_err(),
            "runner settlement descendant differs from authenticated admission"
        );
    }

    #[test]
    fn group_echild_codec_keeps_pending_member_and_retention_fault() {
        let mut expected = model();
        let CaptureRecord::Owned {
            descendant, fault, ..
        } = &mut expected.custody.as_mut().unwrap().record
        else {
            panic!("owned model")
        };
        *descendant = DescendantSlot::Registered(ChildSlot::Pending(3102));
        *fault = Some(CustodyFault::PoisonedRetention);
        let mut encoder = Encoder::default();
        encode(&mut encoder, &expected).unwrap();
        assert_eq!(decode(&mut Decoder::new(&encoder.0)).unwrap(), expected);
        let admission = HelperAdmission::Installed(InstalledHelperAdmission {
            identity: HelperIdentity {
                process: ProcessIdentity {
                    pid: Pid::from_raw(3101).unwrap(),
                    pgid: Pid::from_raw(3101).unwrap(),
                },
                mode: super::super::HelperMode::WaitWithDescendant,
            },
            owner: super::super::RunnerChildOwner::NativeChild,
            descendant: DescendantAdmission::Installed(ProcessIdentity {
                pid: Pid::from_raw(3102).unwrap(),
                pgid: Pid::from_raw(3101).unwrap(),
            }),
            metadata: Some(HelperMetadata {
                streams: StreamCapabilities {
                    stdin: StreamCapability::Pipe(NonZeroUsize::new(4096).unwrap()),
                    stdout: StreamCapability::Pipe(NonZeroUsize::new(8192).unwrap()),
                    stderr: StreamCapability::Pipe(NonZeroUsize::new(4096).unwrap()),
                },
                stdin_pipe_released: false,
            }),
            startup_failure: None,
        });
        validate_identity(&expected, "model-run-31", &admission).unwrap();
        assert!(matches!(
            expected.custody.unwrap().record,
            CaptureRecord::Owned {
                fault: Some(CustodyFault::PoisonedRetention),
                ..
            }
        ));
    }

    #[test]
    fn diagnostic_errors_and_teardown_variants_round_trip_without_normalization() {
        for error in [
            ProcessObservationError::InvalidPid,
            ProcessObservationError::PidfdOpen(3),
            ProcessObservationError::Poll(9),
            ProcessObservationError::UnexpectedReadiness(0x8000),
        ] {
            for teardown in [
                Teardown::NotStarted,
                Teardown::InProgress,
                Teardown::Finished(DrainEnd::Echild),
                Teardown::Finished(DrainEnd::WaitError(4)),
                Teardown::Finished(DrainEnd::UnexpectedNoStatus),
                Teardown::Finished(DrainEnd::EvidenceUnavailable),
            ] {
                let mut expected = model();
                expected.descendant_error = Some(error);
                let CaptureRecord::Owned {
                    teardown: value, ..
                } = &mut expected.custody.as_mut().unwrap().record
                else {
                    panic!("owned model")
                };
                *value = teardown;
                let mut encoder = Encoder::default();
                encode(&mut encoder, &expected).unwrap();
                let mut decoder = Decoder::new(&encoder.0);
                assert_eq!(decode(&mut decoder).unwrap(), expected);
                decoder.finish().unwrap();
            }
        }
    }

    #[test]
    fn private_evidence_codec_retains_waits_without_enrolling_them() {
        let mut expected = model();
        expected.private_evidence = vec![
            PrivateChildEvidence::NotSpawned,
            PrivateChildEvidence::RunnerWait(ConsumedWait::GroupExit(GroupExit {
                pid: 3117,
                code: 1,
                status: 43,
            })),
            PrivateChildEvidence::GuardianWait(GroupExit {
                pid: 3118,
                code: 2,
                status: 9,
            }),
        ];
        let mut encoder = Encoder::default();
        encode(&mut encoder, &expected).unwrap();
        let mut decoder = Decoder::new(&encoder.0);
        let decoded = decode(&mut decoder).unwrap();
        decoder.finish().unwrap();
        assert_eq!(decoded.private_evidence, expected.private_evidence);
        assert_eq!(decoded.custody, expected.custody);
    }

    #[test]
    fn private_pending_or_invalid_guardian_wait_evidence_rejects() {
        let mut encoder = Encoder::default();
        encoder.u32(1);
        encoder.byte(1);
        encode_slot(&mut encoder, ChildSlot::Pending(3117));
        assert_eq!(
            decode_private_evidence(&mut Decoder::new(&encoder.0)).unwrap_err(),
            "private wait evidence is not consumed"
        );
        let mut encoder = Encoder::default();
        encoder.u32(1);
        encoder.byte(2);
        encode_slot(
            &mut encoder,
            ChildSlot::Consumed(ConsumedWait::DirectChild {
                pid: 3118,
                status: ExitStatus::from_raw(43 << 8),
            }),
        );
        assert_eq!(
            decode_private_evidence(&mut Decoder::new(&encoder.0)).unwrap_err(),
            "private guardian evidence is not a group wait"
        );
    }

    #[test]
    fn malformed_receipt_pid_and_exit_class_report_specific_wire_failures() {
        for (pid, code, expected) in [
            (0, 2, "capture receipt contains an invalid PID"),
            (
                3101,
                99,
                "capture receipt contains an invalid group exit status",
            ),
        ] {
            let mut encoder = Encoder::default();
            encoder.byte(1);
            encoder.string("model-run-31").unwrap();
            encoder.byte(1);
            encoder.byte(2);
            encoder.u32(pid);
            encoder.i32(code);
            encoder.i32(9);
            assert_eq!(decode(&mut Decoder::new(&encoder.0)).unwrap_err(), expected);
        }
    }

    #[test]
    fn diagnostic_receipt_observation_journal_preserves_original_failure_head() {
        let mut observation = super::super::RunnerObservation::no_child(
            false,
            "original capture failure; cleanup remains secondary",
        );
        observation.diagnostics = model();
        let before = super::super::BeforeRescueReport {
            admission: super::super::HelperAdmission::NotRequested,
            observation: observation.clone(),
            authority: None,
            cgroup_pids: vec![3100],
            cgroup_error: None,
        };
        let frame =
            super::super::encode_journal_record(&super::super::JournalRecord::BeforeRescue(before))
                .unwrap();
        let decoded = super::super::decode_journal_record(&frame).unwrap();
        let super::super::JournalRecord::BeforeRescue(decoded) = decoded else {
            panic!("before rescue")
        };
        assert_eq!(decoded.observation, observation);
        assert_eq!(
            decoded.observation.detail,
            "original capture failure; cleanup remains secondary"
        );
    }

    #[test]
    fn receipt_payload_still_obeys_existing_frame_bound() {
        let mut observation = super::super::RunnerObservation::no_child(false, "capture failure");
        let mut diagnostics = model();
        diagnostics.custody.as_mut().unwrap().run_id =
            Arc::from("R".repeat(super::super::MAX_FRAME_BYTES + 1));
        observation.diagnostics = diagnostics;
        let payload = super::super::encode_observation(&observation).unwrap();
        assert!(payload.len() > super::super::MAX_FRAME_BYTES);
        let expected = format!("fixture frame too large: {} bytes", payload.len());
        let frame = super::super::Frame {
            kind: super::super::RUNNER_OBSERVATION,
            payload,
        };
        assert_eq!(super::super::encode_frame(&frame).unwrap_err(), expected);
    }
}
