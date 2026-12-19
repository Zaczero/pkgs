use super::*;

pub(super) enum AwaitStep<T, E> {
    Owner(Result<Signal, FixtureFailure>),
    Other(Result<Signal, FixtureFailure>),
    Operation(Result<T, E>),
}

pub(super) async fn next_await_step<T, E, F, Owner, Other>(
    mut future: Pin<&mut F>,
    owner: Owner,
    other: Other,
    operation_first: bool,
) -> AwaitStep<T, E>
where
    F: Future<Output = Result<T, E>>,
    Owner: Future<Output = Result<Signal, FixtureFailure>>,
    Other: Future<Output = Result<Signal, FixtureFailure>>,
{
    if operation_first {
        tokio::select! {
            biased;
            signal = owner => AwaitStep::Owner(signal),
            result = future.as_mut() => AwaitStep::Operation(result),
            signal = other => AwaitStep::Other(signal),
        }
    } else {
        tokio::select! {
            biased;
            signal = owner => AwaitStep::Owner(signal),
            signal = other => AwaitStep::Other(signal),
            result = future.as_mut() => AwaitStep::Operation(result),
        }
    }
}

pub(super) async fn wait_for_signal<F>(
    deadline: Instant,
    phase: FixturePhase,
    detail: &'static str,
    mut poll: F,
) -> Result<Signal, FixtureFailure>
where
    F: FnMut(&mut Context<'_>) -> Option<Signal>,
{
    if Instant::now() >= deadline {
        return Err(FixtureFailure::new(
            phase,
            FixtureFailureClass::Deadline,
            format!("{detail} reached its absolute deadline"),
        ));
    }
    tokio::time::timeout_at(
        deadline.into(),
        std::future::poll_fn(|context| {
            poll(context).map_or(Poll::Pending, |signal| Poll::Ready(Ok(signal)))
        }),
    )
    .await
    .map_err(|_| {
        FixtureFailure::new(
            phase,
            FixtureFailureClass::Deadline,
            format!("{detail} exceeded its absolute deadline"),
        )
    })?
}

pub(super) async fn next_owner_signal(
    owner: &mut Option<MessageStream>,
    deadline: Instant,
    phase: FixturePhase,
) -> Result<Signal, FixtureFailure> {
    wait_for_signal(deadline, phase, "manager owner signal", |context| {
        poll_owner_signal(owner, context)
    })
    .await
}

pub(super) async fn next_other_signal(
    jobs: &mut Option<MessageStream>,
    properties: &mut Option<MessageStream>,
    poll_turn: &mut usize,
    deadline: Instant,
    phase: FixturePhase,
) -> Result<Signal, FixtureFailure> {
    wait_for_signal(deadline, phase, "manager job/property signal", |context| {
        poll_other_signal(jobs, properties, poll_turn, context)
    })
    .await
}

pub(super) async fn await_events<T, F, E>(
    events: &mut Events,
    authority: &mut ManagerAuthority,
    unit: &str,
    future: F,
    deadline: Instant,
    phase: FixturePhase,
) -> Result<T, FixtureFailure>
where
    F: Future<Output = Result<T, E>>,
    E: IntoFixtureFailure,
{
    tokio::pin!(future);
    let mut operation_first = false;
    loop {
        if Instant::now() >= deadline {
            return Err(FixtureFailure::new(
                phase,
                FixtureFailureClass::Deadline,
                "manager operation reached its absolute deadline",
            ));
        }
        let step = next_await_step(
            future.as_mut(),
            next_owner_signal(&mut events.owner_changes, deadline, phase),
            next_other_signal(
                &mut events.jobs,
                &mut events.properties,
                &mut events.poll_turn,
                deadline,
                phase,
            ),
            operation_first,
        )
        .await;
        operation_first = !operation_first;
        match step {
            AwaitStep::Operation(result) => {
                if Instant::now() >= deadline {
                    return Err(FixtureFailure::new(
                        phase,
                        FixtureFailureClass::Deadline,
                        "manager operation completed after its absolute deadline",
                    ));
                }
                if authority.lost || events.poisoned {
                    return Err(authority_error(phase, "systemd manager owner changed"));
                }
                return result.map_err(|error| error.into_fixture_failure(phase));
            },
            AwaitStep::Owner(signal) | AwaitStep::Other(signal) => {
                handle_signal(signal?, events, authority, unit, phase)?;
                if authority.lost || events.poisoned {
                    return Err(authority_error(
                        phase,
                        "systemd manager event stream failed",
                    ));
                }
            },
        }
    }
}

pub(super) trait IntoFixtureFailure {
    fn into_fixture_failure(self, phase: FixturePhase) -> FixtureFailure;
}

pub(in crate::native::capture::native_capture_fixture) async fn read_frame_async(
    stream: &mut UnixStream,
    deadline: Instant,
    phase: FixturePhase,
) -> Result<super::Frame, FixtureFailure> {
    tokio::time::timeout_at(deadline.into(), async {
        let mut header = [0; 7];
        read_exact_async(stream, &mut header, deadline, phase).await?;
        if header[..4] != super::FRAME_MAGIC {
            return Err(protocol_error(
                phase,
                "invalid native capture fixture frame magic",
            ));
        }
        let length = u16::from_le_bytes([header[5], header[6]]) as usize;
        if length > super::MAX_FRAME_BYTES {
            return Err(protocol_error(
                phase,
                format!(
                    "native capture fixture frame exceeds {} bytes",
                    super::MAX_FRAME_BYTES
                ),
            ));
        }
        let mut payload = vec![0; length];
        read_exact_async(stream, &mut payload, deadline, phase).await?;
        Ok(super::Frame {
            kind: header[4],
            payload,
        })
    })
    .await
    .map_err(|_| {
        FixtureFailure::new(
            phase,
            FixtureFailureClass::Deadline,
            "reading fixture control frame exceeded its absolute deadline",
        )
    })?
}

pub(in crate::native::capture::native_capture_fixture) async fn write_frame_async(
    stream: &mut UnixStream,
    frame: &super::Frame,
    deadline: Instant,
    phase: FixturePhase,
) -> Result<(), FixtureFailure> {
    let bytes = super::encode_frame(frame)
        .map_err(|error| protocol_error(phase, format!("encode fixture control frame: {error}")))?;
    tokio::time::timeout_at(deadline.into(), async {
        let mut progress = super::TransferProgress::new(bytes.len());
        while !progress.is_complete() {
            super::ensure_deadline(deadline, phase, "write fixture control frame")?;
            match progress.record(
                stream.try_write(&bytes[progress.offset..]),
                "write fixture control frame",
                "fixture control stream made no write progress",
            ) {
                Ok(super::TransferStep::Progress | super::TransferStep::Interrupted) => {},
                Ok(super::TransferStep::WouldBlock) => stream
                    .writable()
                    .await
                    .map_err(|error| io_failure(phase, "wait for fixture control write", error))?,
                Err(error) => return Err(error.into_fixture_failure(phase)),
            }
        }
        Ok(())
    })
    .await
    .map_err(|_| {
        FixtureFailure::new(
            phase,
            FixtureFailureClass::Deadline,
            "writing fixture control frame exceeded its absolute deadline",
        )
    })?
}

pub(super) async fn read_exact_async(
    stream: &mut UnixStream,
    bytes: &mut [u8],
    deadline: Instant,
    phase: FixturePhase,
) -> Result<(), FixtureFailure> {
    let mut progress = super::TransferProgress::new(bytes.len());
    while !progress.is_complete() {
        super::ensure_deadline(deadline, phase, "read fixture control frame")?;
        let result = stream.try_read(&mut bytes[progress.offset..]);
        if matches!(result, Ok(0)) {
            return Err(protocol_error(
                phase,
                "fixture control stream closed mid-frame",
            ));
        }
        match progress.record(
            result,
            "read fixture control frame",
            "fixture control stream closed mid-frame",
        ) {
            Ok(super::TransferStep::Progress | super::TransferStep::Interrupted) => {},
            Ok(super::TransferStep::WouldBlock) => stream
                .readable()
                .await
                .map_err(|error| io_failure(phase, "wait for fixture control read", error))?,
            Err(error) => return Err(error.into_fixture_failure(phase)),
        }
    }
    Ok(())
}

pub(super) fn io_failure(
    phase: FixturePhase,
    operation: &str,
    error: std::io::Error,
) -> FixtureFailure {
    FixtureFailure::new(
        phase,
        FixtureFailureClass::Io,
        format!("{operation}: {error}"),
    )
}
