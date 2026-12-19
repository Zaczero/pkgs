use super::*;

pub(super) fn encode_observation(observation: &RunnerObservation) -> Result<Vec<u8>, String> {
    let mut encoder = Encoder::default();
    encoder.byte(observation.verdict.code());
    encoder.byte(observation.operation.code());
    encoder.string(&observation.detail)?;
    if let Some(child) = &observation.child {
        encoder.byte(1);
        settlement::encode_installed_helper_admission(&mut encoder, &child.admission)?;
        settlement::encode(&mut encoder, &child.helper_settlement)?;
        settlement::encode(&mut encoder, &child.descendant_settlement)?;
    } else {
        encoder.byte(0);
    }
    diagnostics::encode(&mut encoder, &observation.diagnostics)?;
    encode_native_child_failure_facts(&mut encoder, observation.native_child_failure.as_ref())?;
    Ok(encoder.0)
}

pub(super) fn decode_observation(payload: &[u8]) -> Result<RunnerObservation, String> {
    let mut decoder = Decoder::new(payload);
    let verdict = CaseVerdict::from_code(decoder.byte()?)?;
    let operation = ObservationOperation::from_code(decoder.byte()?)?;
    let detail = decoder.string()?;
    let child = if decoder.boolean()? {
        Some(ChildObservation {
            admission: settlement::decode_installed_helper_admission(&mut decoder)?,
            helper_settlement: settlement::decode(&mut decoder)?,
            descendant_settlement: settlement::decode(&mut decoder)?,
        })
    } else {
        None
    };
    let diagnostics = diagnostics::decode(&mut decoder)?;
    let native_child_failure = decode_native_child_failure_facts(&mut decoder)?;
    decoder.finish()?;
    Ok(RunnerObservation {
        verdict,
        operation,
        detail,
        child,
        diagnostics,
        native_child_failure,
    })
}

pub(super) fn encode_native_child_failure_facts(
    encoder: &mut Encoder,
    failure: Option<&NativeChildFailureFacts>,
) -> Result<(), String> {
    let Some(failure) = failure else {
        encoder.byte(0);
        return Ok(());
    };
    encoder.byte(1);
    encode_native_child_failure_detail_facts(encoder, &failure.primary)?;
    encoder.u32(
        u32::try_from(failure.cleanup.len())
            .map_err(|_| "too many native child cleanup details")?,
    );
    for detail in &failure.cleanup {
        encode_native_child_failure_detail_facts(encoder, detail)?;
    }
    Ok(())
}

pub(super) fn decode_native_child_failure_facts(
    decoder: &mut Decoder<'_>,
) -> Result<Option<NativeChildFailureFacts>, String> {
    if !decoder.boolean()? {
        return Ok(None);
    }
    let primary = decode_native_child_failure_detail_facts(decoder)?;
    let cleanup_count = decoder.u32()?;
    let mut cleanup = Vec::new();
    for _ in 0..cleanup_count {
        cleanup.push(decode_native_child_failure_detail_facts(decoder)?);
    }
    Ok(Some(NativeChildFailureFacts { primary, cleanup }))
}

pub(super) fn encode_native_child_failure_detail_facts(
    encoder: &mut Encoder,
    detail: &super::NativeChildFailureDetailFacts,
) -> Result<(), String> {
    encoder.byte(match detail.operation {
        super::NativeChildOperation::Prepare => 0,
        super::NativeChildOperation::Spawn => 1,
        super::NativeChildOperation::Stdin => 2,
        super::NativeChildOperation::Observe => 3,
    });
    encoder.string(&detail.label)?;
    encode_native_child_cause_facts(encoder, &detail.cause)
}

pub(super) fn decode_native_child_failure_detail_facts(
    decoder: &mut Decoder<'_>,
) -> Result<super::NativeChildFailureDetailFacts, String> {
    let operation = match decoder.byte()? {
        0 => super::NativeChildOperation::Prepare,
        1 => super::NativeChildOperation::Spawn,
        2 => super::NativeChildOperation::Stdin,
        3 => super::NativeChildOperation::Observe,
        _ => return Err("invalid native child operation tag".to_owned()),
    };
    Ok(super::NativeChildFailureDetailFacts {
        operation,
        label: decoder.string()?,
        cause: decode_native_child_cause_facts(decoder)?,
    })
}

pub(super) fn encode_native_child_cause_facts(
    encoder: &mut Encoder,
    cause: &super::NativeChildCauseFacts,
) -> Result<(), String> {
    use super::NativeChildCauseFacts as Cause;
    match cause {
        Cause::Io { error_kind } => {
            encoder.byte(0);
            match error_kind {
                super::NativeChildIoErrorKindFacts::BrokenPipe => encoder.byte(0),
                super::NativeChildIoErrorKindFacts::NotFound => encoder.byte(1),
                super::NativeChildIoErrorKindFacts::Other => encoder.byte(2),
                super::NativeChildIoErrorKindFacts::OtherKind(kind) => {
                    encoder.byte(3);
                    encoder.string(kind)?;
                },
            }
        },
        Cause::TimedOut { duration } => {
            encoder.byte(1);
            encoder.u64(duration.as_secs());
            encoder.u32(duration.subsec_nanos());
        },
        Cause::WorkerPanicked => encoder.byte(2),
        Cause::CleanupFailure => encoder.byte(3),
        Cause::ChildNotInstalled => encoder.byte(4),
        Cause::ChildAlreadyCleanedUp => encoder.byte(5),
        Cause::PipeNotPiped(stream) => {
            encoder.byte(6);
            encode_native_child_stream(encoder, *stream);
        },
        Cause::OutputLimitExceeded { stream, limit } => {
            encoder.byte(7);
            encode_native_child_stream(encoder, *stream);
            encoder.u64(
                u64::try_from(*limit)
                    .map_err(|_| "native child output limit does not fit in fixture format")?,
            );
        },
        Cause::ChildExitStatusUnavailable => encoder.byte(8),
        Cause::CaptureEventChannelDisconnected => encoder.byte(9),
        Cause::ChildStatusNotReaped => encoder.byte(11),
        Cause::WaitEvidenceUnavailable => encoder.byte(12),
        Cause::UnsupportedPlatform => encoder.byte(13),
        Cause::ProcessGroupWaitReturnedNoStatus => encoder.byte(14),
    }
    Ok(())
}

pub(super) fn decode_native_child_cause_facts(
    decoder: &mut Decoder<'_>,
) -> Result<super::NativeChildCauseFacts, String> {
    use super::NativeChildCauseFacts as Cause;
    match decoder.byte()? {
        0 => Ok(Cause::Io {
            error_kind: match decoder.byte()? {
                0 => super::NativeChildIoErrorKindFacts::BrokenPipe,
                1 => super::NativeChildIoErrorKindFacts::NotFound,
                2 => super::NativeChildIoErrorKindFacts::Other,
                3 => super::NativeChildIoErrorKindFacts::OtherKind(decoder.string()?),
                _ => return Err("invalid native child I/O error-kind tag".to_owned()),
            },
        }),
        1 => {
            let seconds = decoder.u64()?;
            let nanoseconds = decoder.u32()?;
            if nanoseconds >= 1_000_000_000 {
                return Err("invalid native child timeout duration".to_owned());
            }
            Ok(Cause::TimedOut {
                duration: Duration::new(seconds, nanoseconds),
            })
        },
        2 => Ok(Cause::WorkerPanicked),
        3 => Ok(Cause::CleanupFailure),
        4 => Ok(Cause::ChildNotInstalled),
        5 => Ok(Cause::ChildAlreadyCleanedUp),
        6 => Ok(Cause::PipeNotPiped(decode_native_child_stream(decoder)?)),
        7 => {
            let stream = decode_native_child_stream(decoder)?;
            let limit = usize::try_from(decoder.u64()?)
                .map_err(|_| "native child output limit does not fit this target")?;
            Ok(Cause::OutputLimitExceeded { stream, limit })
        },
        8 => Ok(Cause::ChildExitStatusUnavailable),
        9 => Ok(Cause::CaptureEventChannelDisconnected),
        11 => Ok(Cause::ChildStatusNotReaped),
        12 => Ok(Cause::WaitEvidenceUnavailable),
        13 => Ok(Cause::UnsupportedPlatform),
        14 => Ok(Cause::ProcessGroupWaitReturnedNoStatus),
        _ => Err("invalid native child cause tag".to_owned()),
    }
}

pub(super) fn encode_native_child_stream(encoder: &mut Encoder, stream: super::NativeChildStream) {
    encoder.byte(match stream {
        super::NativeChildStream::Stdin => 0,
        super::NativeChildStream::Stdout => 1,
        super::NativeChildStream::Stderr => 2,
    });
}

pub(super) fn decode_native_child_stream(
    decoder: &mut Decoder<'_>,
) -> Result<super::NativeChildStream, String> {
    match decoder.byte()? {
        0 => Ok(super::NativeChildStream::Stdin),
        1 => Ok(super::NativeChildStream::Stdout),
        2 => Ok(super::NativeChildStream::Stderr),
        _ => Err("invalid native child stream tag".to_owned()),
    }
}
