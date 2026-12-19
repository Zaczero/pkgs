use super::*;

pub(super) fn helper_main() -> Result<(), String> {
    let socket_path = PathBuf::from(fixture_env(GUARDIAN_SOCKET)?);
    let mode = HelperMode::from_name(&fixture_env(HELPER_MODE)?)?;
    let run_id = fixture_env(RUN_ID)?;
    let startup_deadline = Instant::now() + CONTROLLER_READY;
    let mut control = manager::connect_private_socket(&socket_path, startup_deadline)
        .map_err(|failure| failure.detail)?;
    let pid = Pid::from_raw(std::process::id() as i32)
        .ok_or_else(|| "fixture helper has an invalid process ID".to_owned())?;
    let pgid = getpgid(None).map_err(|error| format!("read helper process group: {error}"))?;
    let identity = HelperIdentity {
        process: ProcessIdentity { pid, pgid },
        mode,
    };
    let identity_start = read_frame(
        &mut control,
        startup_deadline,
        FixturePhase::HelperStartup,
        None,
    )
    .map_err(|failure| failure.detail)?
    .ok_or_else(|| "guardian closed before challenging helper identity".to_owned())?;
    if identity_start.kind != GUARDIAN_HELPER_IDENTITY_START {
        return Err(format!(
            "expected helper identity challenge, received frame {}",
            identity_start.kind
        ));
    }
    let (identity_run_id, challenged_identity) =
        decode_helper_identity_envelope(&identity_start.payload)?;
    if identity_run_id != run_id || challenged_identity != identity {
        let failure = FixtureFailure::new(
            FixturePhase::HelperStartup,
            FixtureFailureClass::Identity,
            "guardian helper identity challenge differs from this process",
        );
        send_helper_start_failure(&mut control, &run_id, identity, &failure, startup_deadline)?;
        return Ok(());
    }
    if mode == HelperMode::CloseBeforeIdentity {
        return Ok(());
    }
    write_frame(
        &mut control,
        Frame {
            kind: HELPER_HELLO,
            payload: encode_helper_identity_envelope(&run_id, identity)?,
        },
        startup_deadline,
        FixturePhase::HelperStartup,
        None,
    )
    .map_err(|failure| failure.detail)?;

    let metadata_start = read_frame(
        &mut control,
        startup_deadline,
        FixturePhase::HelperStartup,
        None,
    )
    .map_err(|failure| failure.detail)?
    .ok_or_else(|| "guardian closed before helper metadata admission".to_owned())?;
    if metadata_start.kind != GUARDIAN_HELPER_METADATA_START {
        return Err(format!(
            "expected helper metadata admission, received frame {}",
            metadata_start.kind
        ));
    }
    let (metadata_run_id, metadata_identity) =
        decode_helper_identity_envelope(&metadata_start.payload)?;
    if metadata_run_id != run_id || metadata_identity != identity {
        let failure = FixtureFailure::new(
            FixturePhase::HelperStartup,
            FixtureFailureClass::Identity,
            "guardian helper metadata admission differs from this process",
        );
        send_helper_start_failure(&mut control, &run_id, identity, &failure, startup_deadline)?;
        return Ok(());
    }

    let metadata = match prepare_helper_metadata(mode) {
        Ok(metadata) => metadata,
        Err(failure) => {
            send_helper_start_failure(&mut control, &run_id, identity, &failure, startup_deadline)?;
            return Ok(());
        },
    };
    let mut metadata_payload = Encoder::default();
    metadata_payload.string(&run_id)?;
    settlement::encode_helper_identity(&mut metadata_payload, identity);
    settlement::encode_helper_metadata(&mut metadata_payload, metadata)?;
    write_frame(
        &mut control,
        Frame {
            kind: HELPER_METADATA,
            payload: metadata_payload.0,
        },
        startup_deadline,
        FixturePhase::HelperStartup,
        None,
    )
    .map_err(|failure| failure.detail)?;

    let mut descendant_stdin = None;
    let mut descendant_child = None;
    if mode.descendant_expected() {
        write_frame(
            &mut control,
            Frame {
                kind: HELPER_DESCENDANT_SPAWN_BEGIN,
                payload: encode_helper_identity_envelope(&run_id, identity)?,
            },
            startup_deadline,
            FixturePhase::HelperStartup,
            None,
        )
        .map_err(|failure| failure.detail)?;
        let spawn_ack = read_frame(
            &mut control,
            startup_deadline,
            FixturePhase::HelperStartup,
            None,
        )
        .map_err(|failure| failure.detail)?
        .ok_or_else(|| "guardian closed before descendant spawn admission".to_owned())?;
        if spawn_ack.kind != GUARDIAN_DESCENDANT_SPAWN_ACK {
            return Err(format!(
                "expected descendant spawn admission, received frame {}",
                spawn_ack.kind
            ));
        }
        let (ack_run_id, ack_identity) = decode_helper_identity_envelope(&spawn_ack.payload)?;
        if ack_run_id != run_id || ack_identity != identity {
            return Err(
                "guardian descendant spawn admission differs from helper identity".to_owned(),
            );
        }
        let child = Command::new("cat")
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn();
        let mut child = match child {
            Ok(child) => child,
            Err(error) => {
                let failure = FixtureFailure::new(
                    FixturePhase::HelperStartup,
                    FixtureFailureClass::Io,
                    format!("spawn fixture pipe reader: {error}"),
                );
                send_descendant_spawn_failure(
                    &mut control,
                    &run_id,
                    identity,
                    &failure,
                    startup_deadline,
                )?;
                return Ok(());
            },
        };
        let descendant_pid = Pid::from_child(&child);
        let descendant_identity = ProcessIdentity {
            pid: descendant_pid,
            pgid: identity.process.pgid,
        };
        descendant_stdin = child.stdin.take();
        descendant_child = Some(child);
        let mut installed_payload = Encoder::default();
        installed_payload.string(&run_id)?;
        settlement::encode_helper_identity(&mut installed_payload, identity);
        settlement::encode_process_identity(&mut installed_payload, descendant_identity);
        write_frame(
            &mut control,
            Frame {
                kind: HELPER_DESCENDANT_INSTALLED,
                payload: installed_payload.0,
            },
            startup_deadline,
            FixturePhase::HelperStartup,
            None,
        )
        .map_err(|failure| failure.detail)?;
        let enrolled = read_frame(
            &mut control,
            startup_deadline,
            FixturePhase::HelperStartup,
            None,
        )
        .map_err(|failure| failure.detail)?
        .ok_or_else(|| "guardian closed before descendant enrollment".to_owned())?;
        if enrolled.kind != GUARDIAN_HELPER_DESCENDANT_ENROLLED_ACK {
            return Err(format!(
                "expected descendant enrollment acknowledgement, received frame {}",
                enrolled.kind
            ));
        }
        let (enrolled_run_id, enrolled_identity, enrolled_descendant) =
            decode_descendant_identity_envelope(&enrolled.payload)?;
        if enrolled_run_id != run_id
            || enrolled_identity != identity
            || enrolled_descendant != descendant_identity
        {
            return Err("guardian descendant enrollment differs from its identity".to_owned());
        }
    };
    let ready_ack = read_frame(
        &mut control,
        startup_deadline,
        FixturePhase::HelperStartup,
        None,
    )
    .map_err(|failure| failure.detail)?
    .ok_or_else(|| "helper control stream closed before readiness acknowledgement".to_owned())?;
    if ready_ack.kind != HELPER_READY_ACK {
        return Err(format!(
            "expected helper readiness acknowledgement, received frame {}",
            ready_ack.kind
        ));
    }
    let (ack_run_id, ack_identity) = decode_helper_identity_envelope(&ready_ack.payload)?;
    if ack_run_id != run_id || ack_identity != identity {
        return Err("helper readiness acknowledgement differs from its identity".to_owned());
    }

    match mode {
        HelperMode::WaitWithClosedStdin
        | HelperMode::WaitWithoutReading
        | HelperMode::WaitWithDescendant => {
            wait_for_helper_stop(&mut control, Instant::now() + FIXTURE_DEADLINE)?;
        },
        HelperMode::ReadAll => {
            let stdin_capacity = metadata
                .streams
                .stdin
                .pipe_capacity()
                .ok_or_else(|| "read-all helper requires piped stdin".to_owned())?
                .get();
            let mut input = Vec::new();
            io::stdin()
                .read_to_end(&mut input)
                .map_err(|error| format!("read helper stdin: {error}"))?;
            if input.iter().any(|byte| *byte != b'I') || input.len() <= stdin_capacity {
                return Err(format!(
                    "helper received {} input bytes with capacity {stdin_capacity}",
                    input.len()
                ));
            }
            io::stdout()
                .write_all(b"NATIVE_CAPTURE_INPUT_OK\n")
                .map_err(|error| format!("write helper marker: {error}"))?;
        },
        HelperMode::ReadEmpty => {
            let mut input = Vec::new();
            io::stdin()
                .read_to_end(&mut input)
                .map_err(|error| format!("read empty-input helper stdin: {error}"))?;
            if !input.is_empty() {
                return Err(format!(
                    "empty-input helper received {} unexpected bytes",
                    input.len()
                ));
            }
            io::stdout()
                .write_all(b"NATIVE_CAPTURE_EMPTY_STDIN_EOF\n")
                .map_err(|error| format!("write empty-input helper marker: {error}"))?;
        },
        HelperMode::Duplex => {
            let stdin_capacity = metadata
                .streams
                .stdin
                .pipe_capacity()
                .ok_or_else(|| "duplex helper requires piped stdin".to_owned())?
                .get();
            let stdout_capacity = metadata
                .streams
                .stdout
                .pipe_capacity()
                .ok_or_else(|| "duplex helper requires piped stdout".to_owned())?
                .get();
            let output_length = stdout_capacity
                .checked_add(64)
                .filter(|length| *length < 1024 * 1024)
                .ok_or_else(|| format!("invalid helper stdout capacity {stdout_capacity}"))?;
            io::stdout()
                .write_all(&vec![b'O'; output_length])
                .and_then(|()| io::stdout().write_all(b"NATIVE_CAPTURE_DUPLEX_OK\n"))
                .and_then(|()| io::stdout().flush())
                .map_err(|error| format!("write duplex output: {error}"))?;
            let mut input = Vec::new();
            io::stdin()
                .read_to_end(&mut input)
                .map_err(|error| format!("read duplex input: {error}"))?;
            if input.iter().any(|byte| *byte != b'I') || input.len() <= stdin_capacity {
                return Err(format!(
                    "duplex helper received {} input bytes with capacity {stdin_capacity}",
                    input.len()
                ));
            }
        },
        HelperMode::ExitAfterFirstByte => {
            // Stdin's buffer can drain the remaining pipe data and hide the expected EPIPE.
            let mut first = [0];
            let read =
                rustix::io::retry_on_intr(|| rustix::io::read(rustix::stdio::stdin(), &mut first))
                    .map_err(|error| format!("read first helper input byte: {error}"))?;
            if read != first.len() {
                return Err(format!("read {read} helper input bytes; expected one"));
            }
            let _first_input = first[0];
        },
        HelperMode::ExitNonzero => {
            io::stdout()
                .write_all(b"NATIVE_CAPTURE_NONZERO_OK\n")
                .map_err(|error| format!("write nonzero helper marker: {error}"))?;
            std::process::exit(17);
        },
        HelperMode::ExitSuccessWithDescendant => {
            io::stdout()
                .write_all(b"NATIVE_CAPTURE_GROUP_OK\n")
                .map_err(|error| format!("write descendant helper marker: {error}"))?;
        },
        HelperMode::FloodOutput => {
            let mut out = io::stdout().lock();
            let block = [b'F'; 8192];
            loop {
                out.write_all(&block)
                    .map_err(|error| format!("write helper flood: {error}"))?;
                out.flush()
                    .map_err(|error| format!("flush helper flood: {error}"))?;
            }
        },
        HelperMode::CloseBeforeIdentity => {
            return Err("close-before-identity helper passed its identity gate".to_owned());
        },
    }
    let _descendant_stdin = descendant_stdin;
    let _descendant_child = descendant_child;
    Ok(())
}

pub(super) fn encode_helper_identity_envelope(
    run_id: &str,
    identity: HelperIdentity,
) -> Result<Vec<u8>, String> {
    let mut encoder = Encoder::default();
    encoder.string(run_id)?;
    settlement::encode_helper_identity(&mut encoder, identity);
    Ok(encoder.0)
}

pub(super) fn decode_helper_identity_envelope(
    payload: &[u8],
) -> Result<(String, HelperIdentity), String> {
    let mut decoder = Decoder::new(payload);
    let run_id = decoder.string()?;
    let identity = settlement::decode_helper_identity(&mut decoder)?;
    decoder.finish()?;
    Ok((run_id, identity))
}

pub(super) fn decode_descendant_identity_envelope(
    payload: &[u8],
) -> Result<(String, HelperIdentity, ProcessIdentity), String> {
    let mut decoder = Decoder::new(payload);
    let run_id = decoder.string()?;
    let helper = settlement::decode_helper_identity(&mut decoder)?;
    let descendant = settlement::decode_process_identity(&mut decoder)?;
    decoder.finish()?;
    Ok((run_id, helper, descendant))
}

pub(super) fn helper_identity_for_child(
    child: &Child,
    mode: HelperMode,
) -> Result<HelperIdentity, FixtureFailure> {
    let pid = Pid::from_child(child);
    let pgid = getpgid(Some(pid)).map_err(|error| {
        FixtureFailure::new(
            FixturePhase::HelperStartup,
            FixtureFailureClass::Io,
            format!("read fixture helper process group: {error}"),
        )
    })?;
    Ok(HelperIdentity {
        process: ProcessIdentity { pid, pgid },
        mode,
    })
}

pub(super) fn decode_spawn_admission(
    payload: &[u8],
) -> Result<(String, HelperMode, RunnerChildOwner), String> {
    let mut decoder = Decoder::new(payload);
    let run_id = decoder.string()?;
    let mode = HelperMode::from_code(decoder.byte()?)?;
    let owner = settlement::runner_child_owner_from_code(decoder.byte()?)?;
    decoder.finish()?;
    Ok((run_id, mode, owner))
}

pub(super) fn decode_runner_settlement(
    payload: &[u8],
) -> Result<(String, HelperAdmission, FixtureFailure), String> {
    let mut decoder = Decoder::new(payload);
    let run_id = decoder.string()?;
    let admission = settlement::decode_helper_admission(&mut decoder)?;
    let failure = decode_failure(&mut decoder)?;
    decoder.finish()?;
    Ok((run_id, admission, failure))
}

pub(super) fn decode_helper_enrollment_rejection(
    payload: &[u8],
) -> Result<(String, HelperIdentity, RunnerChildOwner, FixtureFailure), String> {
    let mut decoder = Decoder::new(payload);
    let run_id = decoder.string()?;
    let identity = settlement::decode_helper_identity(&mut decoder)?;
    let owner = settlement::runner_child_owner_from_code(decoder.byte()?)?;
    let failure = decode_failure(&mut decoder)?;
    decoder.finish()?;
    if failure.phase != FixturePhase::HelperStartup {
        return Err("helper enrollment rejection is outside HelperStartup".to_owned());
    }
    Ok((run_id, identity, owner, failure))
}

pub(super) fn decode_helper_spawn_rejection(
    payload: &[u8],
) -> Result<(String, HelperMode, RunnerChildOwner, FixtureFailure), String> {
    let mut decoder = Decoder::new(payload);
    let run_id = decoder.string()?;
    let mode = HelperMode::from_code(decoder.byte()?)?;
    let owner = settlement::runner_child_owner_from_code(decoder.byte()?)?;
    let failure = decode_failure(&mut decoder)?;
    decoder.finish()?;
    if failure.phase != FixturePhase::HelperStartup {
        return Err("helper spawn rejection is outside HelperStartup".to_owned());
    }
    Ok((run_id, mode, owner, failure))
}

pub(super) fn send_helper_start_failure(
    control: &mut UnixStream,
    run_id: &str,
    identity: HelperIdentity,
    failure: &FixtureFailure,
    deadline: Instant,
) -> Result<(), String> {
    let mut encoder = Encoder::default();
    encoder.string(run_id)?;
    settlement::encode_helper_identity(&mut encoder, identity);
    encode_failure(&mut encoder, failure)?;
    write_frame(
        control,
        Frame {
            kind: HELPER_START_FAILED,
            payload: encoder.0,
        },
        deadline,
        FixturePhase::HelperStartup,
        None,
    )
    .map_err(|failure| failure.detail)
}

pub(super) fn send_descendant_spawn_failure(
    control: &mut UnixStream,
    run_id: &str,
    identity: HelperIdentity,
    failure: &FixtureFailure,
    deadline: Instant,
) -> Result<(), String> {
    let mut encoder = Encoder::default();
    encoder.string(run_id)?;
    settlement::encode_helper_identity(&mut encoder, identity);
    encode_failure(&mut encoder, failure)?;
    write_frame(
        control,
        Frame {
            kind: HELPER_DESCENDANT_NOT_SPAWNED,
            payload: encoder.0,
        },
        deadline,
        FixturePhase::HelperStartup,
        None,
    )
    .map_err(|failure| failure.detail)
}

pub(super) fn stream_capability(
    fd: &impl AsFd,
    name: &str,
) -> Result<StreamCapability, FixtureFailure> {
    stream_capability_from_stat(rustix::fs::fstat(fd), name, || {
        rustix::pipe::fcntl_getpipe_size(fd)
    })
}

pub(super) fn stream_capability_from_stat(
    stat: Result<rustix::fs::Stat, rustix::io::Errno>,
    name: &str,
    pipe_capacity: impl FnOnce() -> Result<usize, rustix::io::Errno>,
) -> Result<StreamCapability, FixtureFailure> {
    let stat = stat.map_err(|error| {
        FixtureFailure::new(
            FixturePhase::HelperStartup,
            FixtureFailureClass::Io,
            format!("inspect helper {name} descriptor: {error}"),
        )
    })?;
    if rustix::fs::FileType::from_raw_mode(stat.st_mode) != rustix::fs::FileType::Fifo {
        return Ok(StreamCapability::NonPipe);
    }
    let capacity = pipe_capacity().map_err(|error| {
        FixtureFailure::new(
            FixturePhase::HelperStartup,
            FixtureFailureClass::Io,
            format!("read helper {name} pipe capacity: {error}"),
        )
    })?;
    let capacity = NonZeroUsize::new(capacity).ok_or_else(|| {
        FixtureFailure::new(
            FixturePhase::HelperStartup,
            FixtureFailureClass::Io,
            format!("helper {name} pipe reported zero capacity"),
        )
    })?;
    Ok(StreamCapability::Pipe(capacity))
}

pub(super) fn probe_helper_streams() -> Result<StreamCapabilities, FixtureFailure> {
    Ok(StreamCapabilities {
        stdin: stream_capability(&rustix::stdio::stdin(), "stdin")?,
        stdout: stream_capability(&rustix::stdio::stdout(), "stdout")?,
        stderr: stream_capability(&rustix::stdio::stderr(), "stderr")?,
    })
}

pub(super) fn replace_helper_stdin_with_null(
    current: StreamCapability,
) -> Result<StreamCapability, FixtureFailure> {
    if !matches!(current, StreamCapability::Pipe(_)) {
        return Err(FixtureFailure::new(
            FixturePhase::HelperStartup,
            FixtureFailureClass::Protocol,
            "closed-stdin helper requires a piped stdin read end",
        ));
    }
    let null = File::open("/dev/null").map_err(|error| {
        FixtureFailure::new(
            FixturePhase::HelperStartup,
            FixtureFailureClass::Io,
            format!("open null stdin replacement: {error}"),
        )
    })?;
    rustix::stdio::dup2_stdin(&null).map_err(|error| {
        FixtureFailure::new(
            FixturePhase::HelperStartup,
            FixtureFailureClass::Io,
            format!("replace helper stdin with null: {error}"),
        )
    })?;
    let capability = stream_capability(&rustix::stdio::stdin(), "stdin")?;
    if capability != StreamCapability::NonPipe {
        return Err(FixtureFailure::new(
            FixturePhase::HelperStartup,
            FixtureFailureClass::Protocol,
            "null stdin replacement remained a pipe",
        ));
    }
    Ok(capability)
}

pub(super) fn prepare_helper_metadata(mode: HelperMode) -> Result<HelperMetadata, FixtureFailure> {
    let mut streams = probe_helper_streams()?;
    let stdin_pipe_released = if mode == HelperMode::WaitWithClosedStdin {
        streams.stdin = replace_helper_stdin_with_null(streams.stdin)?;
        true
    } else {
        false
    };
    if mode == HelperMode::Duplex {
        if !matches!(streams.stdout, StreamCapability::Pipe(_)) {
            return Err(FixtureFailure::new(
                FixturePhase::HelperStartup,
                FixtureFailureClass::Protocol,
                "duplex helper requires piped stdout",
            ));
        }
        rustix::pipe::fcntl_setpipe_size(rustix::stdio::stdout(), 4096).map_err(|error| {
            FixtureFailure::new(
                FixturePhase::HelperStartup,
                FixtureFailureClass::Io,
                format!("set duplex helper stdout capacity: {error}"),
            )
        })?;
        streams.stdout = stream_capability(&rustix::stdio::stdout(), "stdout")?;
    }
    let metadata = HelperMetadata {
        streams,
        stdin_pipe_released,
    };
    settlement::validate_metadata(mode, metadata).map_err(|detail| {
        FixtureFailure::new(
            FixturePhase::HelperStartup,
            FixtureFailureClass::Protocol,
            detail,
        )
    })?;
    Ok(metadata)
}

pub(super) fn wait_for_helper_stop(
    stream: &mut UnixStream,
    deadline: Instant,
) -> Result<(), String> {
    match read_frame(stream, deadline, FixturePhase::Running, None)
        .map_err(|failure| failure.detail)?
    {
        Some(frame) if frame.kind == HELPER_STOP => Ok(()),
        Some(frame) => Err(format!("unexpected helper control frame {}", frame.kind)),
        None => Ok(()),
    }
}

pub(super) fn encode_helper(helper: &HelperInfo) -> Result<Vec<u8>, String> {
    let mut encoder = Encoder::default();
    settlement::encode_helper_info(&mut encoder, helper)?;
    Ok(encoder.0)
}

pub(super) fn decode_helper(payload: &[u8]) -> Result<HelperInfo, String> {
    let mut decoder = Decoder::new(payload);
    let helper = settlement::decode_helper_info(&mut decoder)?;
    decoder.finish()?;
    Ok(helper)
}

pub(super) fn encode_pids(encoder: &mut Encoder, pids: &[u32]) -> Result<(), String> {
    if pids.len() > 64 {
        return Err(format!(
            "fixture cgroup has too many processes: {}",
            pids.len()
        ));
    }
    if pids.contains(&0) {
        return Err("fixture cgroup contains PID 0".to_owned());
    }
    encoder.byte(pids.len() as u8);
    for pid in pids {
        encoder.u32(*pid);
    }
    Ok(())
}

pub(super) fn decode_pids(decoder: &mut Decoder<'_>) -> Result<Vec<u32>, String> {
    let count = decoder.byte()? as usize;
    if count > 64 {
        return Err(format!("fixture process count exceeds bound: {count}"));
    }
    (0..count)
        .map(|_| {
            let pid = decoder.u32()?;
            if pid == 0 {
                Err("fixture cgroup contains PID 0".to_owned())
            } else {
                Ok(pid)
            }
        })
        .collect()
}
