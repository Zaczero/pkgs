use super::*;

pub(in crate::native::capture::native_capture_fixture) fn validate_helper_admission(
    admission: &HelperAdmission,
) -> Result<(), String> {
    match admission {
        HelperAdmission::NotRequested | HelperAdmission::SpawnPending { .. } => {},
        HelperAdmission::NotSpawned { failure, .. } => {
            if failure.phase != super::FixturePhase::HelperStartup {
                return Err("not-spawned failure is outside HelperStartup".to_owned());
            }
        },
        HelperAdmission::Installed(installed) => validate_installed_admission(installed)?,
    }
    Ok(())
}

pub(in crate::native::capture::native_capture_fixture) fn validate_admission_transition(
    current: &HelperAdmission,
    next: &HelperAdmission,
) -> Result<(), String> {
    validate_helper_admission(current)?;
    validate_helper_admission(next)?;
    let valid = match (current, next) {
        (HelperAdmission::NotRequested, HelperAdmission::SpawnPending { .. }) => true,
        (
            HelperAdmission::SpawnPending {
                mode: before_mode,
                owner: before_owner,
            },
            HelperAdmission::NotSpawned {
                mode: after_mode,
                owner: after_owner,
                failure: _,
            },
        ) => before_mode == after_mode && before_owner == after_owner,
        (HelperAdmission::SpawnPending { mode, owner }, HelperAdmission::Installed(installed)) => {
            installed.identity.mode == *mode
                && installed.owner == *owner
                && installed.metadata.is_none()
                && match (installed.descendant, installed.startup_failure.as_ref()) {
                    (DescendantAdmission::NotPermitted, None) => true,
                    (DescendantAdmission::Absent, Some(failure)) => {
                        failure.phase == super::FixturePhase::HelperStartup
                    },
                    _ => false,
                }
        },
        (HelperAdmission::Installed(before), HelperAdmission::Installed(after))
            if before.identity == after.identity && before.owner == after.owner =>
        {
            let descendant_progress = match (before.descendant, after.descendant) {
                (DescendantAdmission::NotPermitted, DescendantAdmission::Installing)
                | (DescendantAdmission::NotPermitted, DescendantAdmission::Absent)
                | (DescendantAdmission::Installing, DescendantAdmission::Absent) => true,
                (DescendantAdmission::NotPermitted, DescendantAdmission::Installed(identity)) => {
                    after.identity.mode.descendant_expected()
                        && identity.pgid == after.identity.process.pgid
                },
                (DescendantAdmission::Installing, DescendantAdmission::Installed(identity)) => {
                    after.identity.mode.descendant_expected()
                        && identity.pgid == after.identity.process.pgid
                },
                (before, after) if before == after => true,
                _ => false,
            };
            let metadata_progress = match (before.metadata, after.metadata) {
                (None, Some(_)) => true,
                (before, after) => before == after,
            };
            let failure_progress = match (&before.startup_failure, &after.startup_failure) {
                (None, Some(_)) => true,
                (before, after) => before == after,
            };
            descendant_progress && metadata_progress && failure_progress && before != after
        },
        _ => false,
    };
    if valid {
        Ok(())
    } else {
        Err(format!(
            "invalid helper-admission transition {current:?} -> {next:?}"
        ))
    }
}

pub(in crate::native::capture::native_capture_fixture) fn encode_pid(
    encoder: &mut Encoder,
    pid: Pid,
) {
    encoder.u32(pid.as_raw_nonzero().get() as u32);
}

pub(in crate::native::capture::native_capture_fixture) fn decode_pid(
    decoder: &mut Decoder<'_>,
) -> Result<Pid, String> {
    let raw = i32::try_from(decoder.u32()?).map_err(|_| "fixture PID exceeds i32".to_owned())?;
    Pid::from_raw(raw).ok_or_else(|| "fixture PID must be positive".to_owned())
}

pub(in crate::native::capture::native_capture_fixture) fn encode_process_identity(
    encoder: &mut Encoder,
    identity: ProcessIdentity,
) {
    encode_pid(encoder, identity.pid);
    encode_pid(encoder, identity.pgid);
}

pub(in crate::native::capture::native_capture_fixture) fn decode_process_identity(
    decoder: &mut Decoder<'_>,
) -> Result<ProcessIdentity, String> {
    Ok(ProcessIdentity {
        pid: decode_pid(decoder)?,
        pgid: decode_pid(decoder)?,
    })
}

pub(in crate::native::capture::native_capture_fixture) fn encode_helper_identity(
    encoder: &mut Encoder,
    identity: HelperIdentity,
) {
    encode_process_identity(encoder, identity.process);
    encoder.byte(identity.mode.code());
}

pub(in crate::native::capture::native_capture_fixture) fn decode_helper_identity(
    decoder: &mut Decoder<'_>,
) -> Result<HelperIdentity, String> {
    Ok(HelperIdentity {
        process: decode_process_identity(decoder)?,
        mode: HelperMode::from_code(decoder.byte()?)?,
    })
}

pub(super) fn encode_stream_capability(
    encoder: &mut Encoder,
    capability: StreamCapability,
) -> Result<(), String> {
    match capability {
        StreamCapability::NonPipe => encoder.byte(0),
        StreamCapability::Pipe(capacity) => {
            let capacity = u32::try_from(capacity.get())
                .map_err(|_| "fixture pipe capacity exceeds u32".to_owned())?;
            encoder.byte(1);
            encoder.u32(capacity);
        },
    }
    Ok(())
}

pub(super) fn decode_stream_capability(
    decoder: &mut Decoder<'_>,
) -> Result<StreamCapability, String> {
    match decoder.byte()? {
        0 => Ok(StreamCapability::NonPipe),
        1 => {
            let capacity = NonZeroUsize::new(decoder.u32()? as usize)
                .ok_or_else(|| "fixture pipe capacity must be positive".to_owned())?;
            Ok(StreamCapability::Pipe(capacity))
        },
        _ => Err("invalid fixture stream capability tag".to_owned()),
    }
}

fn encode_stream_capabilities(
    encoder: &mut Encoder,
    streams: StreamCapabilities,
) -> Result<(), String> {
    encode_stream_capability(encoder, streams.stdin)?;
    encode_stream_capability(encoder, streams.stdout)?;
    encode_stream_capability(encoder, streams.stderr)
}

fn decode_stream_capabilities(decoder: &mut Decoder<'_>) -> Result<StreamCapabilities, String> {
    Ok(StreamCapabilities {
        stdin: decode_stream_capability(decoder)?,
        stdout: decode_stream_capability(decoder)?,
        stderr: decode_stream_capability(decoder)?,
    })
}

pub(in crate::native::capture::native_capture_fixture) fn encode_helper_metadata(
    encoder: &mut Encoder,
    metadata: HelperMetadata,
) -> Result<(), String> {
    encode_stream_capabilities(encoder, metadata.streams)?;
    encoder.byte(u8::from(metadata.stdin_pipe_released));
    Ok(())
}

pub(in crate::native::capture::native_capture_fixture) fn decode_helper_metadata(
    decoder: &mut Decoder<'_>,
) -> Result<HelperMetadata, String> {
    Ok(HelperMetadata {
        streams: decode_stream_capabilities(decoder)?,
        stdin_pipe_released: decoder.boolean()?,
    })
}

pub(in crate::native::capture::native_capture_fixture) fn encode_helper_info(
    encoder: &mut Encoder,
    helper: &HelperInfo,
) -> Result<(), String> {
    validate_helper_info(helper)?;
    encode_helper_identity(encoder, helper.identity);
    encoder.byte(runner_child_owner_code(helper.owner));
    encode_helper_metadata(encoder, helper.metadata)?;
    encoder.byte(u8::from(helper.descendant.is_some()));
    if let Some(descendant) = helper.descendant {
        encode_process_identity(encoder, descendant);
    }
    Ok(())
}

pub(in crate::native::capture::native_capture_fixture) fn decode_helper_info(
    decoder: &mut Decoder<'_>,
) -> Result<HelperInfo, String> {
    let identity = decode_helper_identity(decoder)?;
    let owner = runner_child_owner_from_code(decoder.byte()?)?;
    let metadata = decode_helper_metadata(decoder)?;
    let descendant = if decoder.boolean()? {
        Some(decode_process_identity(decoder)?)
    } else {
        None
    };
    let expected = HelperMode::descendant_expected(identity.mode);
    if descendant.is_some() != expected {
        return Err("helper readiness descendant differs from its mode".to_owned());
    }
    let helper = HelperInfo {
        identity,
        owner,
        metadata,
        descendant,
    };
    validate_helper_info(&helper)?;
    Ok(helper)
}

fn validate_helper_info(helper: &HelperInfo) -> Result<(), String> {
    validate_installed_admission(&helper.installed_admission())
}

fn encode_descendant_admission(encoder: &mut Encoder, descendant: DescendantAdmission) {
    match descendant {
        DescendantAdmission::NotPermitted => encoder.byte(0),
        DescendantAdmission::Installing => encoder.byte(1),
        DescendantAdmission::Absent => encoder.byte(2),
        DescendantAdmission::Installed(identity) => {
            encoder.byte(3);
            encode_process_identity(encoder, identity);
        },
    }
}

fn decode_descendant_admission(decoder: &mut Decoder<'_>) -> Result<DescendantAdmission, String> {
    match decoder.byte()? {
        0 => Ok(DescendantAdmission::NotPermitted),
        1 => Ok(DescendantAdmission::Installing),
        2 => Ok(DescendantAdmission::Absent),
        3 => Ok(DescendantAdmission::Installed(decode_process_identity(
            decoder,
        )?)),
        _ => Err("invalid descendant admission tag".to_owned()),
    }
}

pub(in crate::native::capture::native_capture_fixture) fn encode_installed_helper_admission(
    encoder: &mut Encoder,
    installed: &InstalledHelperAdmission,
) -> Result<(), String> {
    validate_installed_admission(installed)?;
    encode_helper_identity(encoder, installed.identity);
    encoder.byte(runner_child_owner_code(installed.owner));
    encode_descendant_admission(encoder, installed.descendant);
    encoder.byte(u8::from(installed.metadata.is_some()));
    if let Some(metadata) = installed.metadata {
        encode_helper_metadata(encoder, metadata)?;
    }
    encoder.byte(u8::from(installed.startup_failure.is_some()));
    if let Some(failure) = &installed.startup_failure {
        super::encode_failure(encoder, failure)?;
    }
    Ok(())
}

pub(in crate::native::capture::native_capture_fixture) fn decode_installed_helper_admission(
    decoder: &mut Decoder<'_>,
) -> Result<InstalledHelperAdmission, String> {
    let identity = decode_helper_identity(decoder)?;
    let owner = runner_child_owner_from_code(decoder.byte()?)?;
    let descendant = decode_descendant_admission(decoder)?;
    let metadata = if decoder.boolean()? {
        Some(decode_helper_metadata(decoder)?)
    } else {
        None
    };
    let startup_failure = if decoder.boolean()? {
        Some(super::decode_failure(decoder)?)
    } else {
        None
    };
    let installed = InstalledHelperAdmission {
        identity,
        owner,
        descendant,
        metadata,
        startup_failure,
    };
    validate_installed_admission(&installed)?;
    Ok(installed)
}

pub(in crate::native::capture::native_capture_fixture) fn encode_helper_admission(
    encoder: &mut Encoder,
    admission: &HelperAdmission,
) -> Result<(), String> {
    validate_helper_admission(admission)?;
    match admission {
        HelperAdmission::NotRequested => encoder.byte(0),
        HelperAdmission::SpawnPending { mode, owner } => {
            encoder.byte(1);
            encoder.byte(mode.code());
            encoder.byte(runner_child_owner_code(*owner));
        },
        HelperAdmission::NotSpawned {
            mode,
            owner,
            failure,
        } => {
            encoder.byte(2);
            encoder.byte(mode.code());
            encoder.byte(runner_child_owner_code(*owner));
            super::encode_failure(encoder, failure)?;
        },
        HelperAdmission::Installed(installed) => {
            encoder.byte(3);
            encode_installed_helper_admission(encoder, installed)?;
        },
    }
    Ok(())
}

pub(in crate::native::capture::native_capture_fixture) fn decode_helper_admission(
    decoder: &mut Decoder<'_>,
) -> Result<HelperAdmission, String> {
    let admission = match decoder.byte()? {
        0 => Ok(HelperAdmission::NotRequested),
        1 => Ok(HelperAdmission::SpawnPending {
            mode: HelperMode::from_code(decoder.byte()?)?,
            owner: runner_child_owner_from_code(decoder.byte()?)?,
        }),
        2 => Ok(HelperAdmission::NotSpawned {
            mode: HelperMode::from_code(decoder.byte()?)?,
            owner: runner_child_owner_from_code(decoder.byte()?)?,
            failure: super::decode_failure(decoder)?,
        }),
        3 => Ok(HelperAdmission::Installed(
            decode_installed_helper_admission(decoder)?,
        )),
        _ => Err("invalid helper admission tag".to_owned()),
    }?;
    validate_helper_admission(&admission)?;
    Ok(admission)
}

pub(in crate::native::capture::native_capture_fixture) fn runner_child_owner_code(
    owner: RunnerChildOwner,
) -> u8 {
    match owner {
        RunnerChildOwner::NativeChild => 0,
        RunnerChildOwner::RawControl => 1,
    }
}

pub(in crate::native::capture::native_capture_fixture) fn runner_child_owner_from_code(
    code: u8,
) -> Result<RunnerChildOwner, String> {
    match code {
        0 => Ok(RunnerChildOwner::NativeChild),
        1 => Ok(RunnerChildOwner::RawControl),
        _ => Err("invalid runner child-owner tag".to_owned()),
    }
}
