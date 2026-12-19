use super::*;

pub(super) fn write_frame(
    stream: &mut UnixStream,
    frame: Frame,
    deadline: Instant,
    phase: FixturePhase,
    controller: Option<&mut ControllerLink>,
) -> Result<(), FixtureFailure> {
    let bytes = encode_frame(&frame).map_err(|error| {
        FixtureFailure::new(
            phase,
            FixtureFailureClass::Protocol,
            format!("encode fixture control frame: {error}"),
        )
    })?;
    write_exact_deadline(stream, &bytes, deadline, phase, controller)
}

pub(super) fn encode_frame(frame: &Frame) -> Result<Vec<u8>, String> {
    if frame.payload.len() > MAX_FRAME_BYTES || frame.payload.len() > u16::MAX as usize {
        return Err(format!(
            "fixture frame too large: {} bytes",
            frame.payload.len()
        ));
    }
    let mut bytes = Vec::with_capacity(7 + frame.payload.len());
    bytes.extend_from_slice(&FRAME_MAGIC);
    bytes.push(frame.kind);
    bytes.extend_from_slice(&(frame.payload.len() as u16).to_le_bytes());
    bytes.extend_from_slice(&frame.payload);
    Ok(bytes)
}

pub(super) fn decode_encoded_frames(bytes: &[u8]) -> Result<Vec<Frame>, String> {
    let mut frames = Vec::new();
    let mut cursor = 0;
    while cursor < bytes.len() {
        let header_end = cursor
            .checked_add(7)
            .ok_or_else(|| "fixture report header overflow".to_owned())?;
        let header = bytes
            .get(cursor..header_end)
            .ok_or_else(|| "truncated fixture report header".to_owned())?;
        if header[..4] != FRAME_MAGIC {
            return Err("invalid encoded fixture report frame".to_owned());
        }
        let length = u16::from_le_bytes([header[5], header[6]]) as usize;
        if length > MAX_FRAME_BYTES {
            return Err(format!(
                "fixture report frame exceeds {MAX_FRAME_BYTES} bytes"
            ));
        }
        let end = header_end
            .checked_add(length)
            .ok_or_else(|| "fixture report payload overflow".to_owned())?;
        let payload = bytes
            .get(header_end..end)
            .ok_or_else(|| "truncated fixture report payload".to_owned())?
            .to_vec();
        frames.push(Frame {
            kind: header[4],
            payload,
        });
        cursor = end;
    }
    Ok(frames)
}

pub(super) fn read_frame(
    stream: &mut UnixStream,
    deadline: Instant,
    phase: FixturePhase,
    controller: Option<&mut ControllerLink>,
) -> Result<Option<Frame>, FixtureFailure> {
    let mut controller = controller;
    let mut header = [0; 7];
    if !read_exact_deadline(
        stream,
        &mut header,
        deadline,
        true,
        phase,
        controller.as_deref_mut(),
    )? {
        return Ok(None);
    }
    if header[..4] != FRAME_MAGIC {
        return Err(FixtureFailure::new(
            phase,
            FixtureFailureClass::Protocol,
            "invalid native capture fixture frame magic",
        ));
    }
    let length = u16::from_le_bytes([header[5], header[6]]) as usize;
    if length > MAX_FRAME_BYTES {
        return Err(FixtureFailure::new(
            phase,
            FixtureFailureClass::Protocol,
            format!("native capture fixture frame exceeds {MAX_FRAME_BYTES} bytes"),
        ));
    }
    let mut payload = vec![0; length];
    read_exact_deadline(stream, &mut payload, deadline, false, phase, controller)?;
    Ok(Some(Frame {
        kind: header[4],
        payload,
    }))
}

pub(super) fn read_exact_deadline(
    stream: &mut UnixStream,
    bytes: &mut [u8],
    deadline: Instant,
    allow_boundary_eof: bool,
    phase: FixturePhase,
    mut controller: Option<&mut ControllerLink>,
) -> Result<bool, FixtureFailure> {
    let mut progress = TransferProgress::new(bytes.len());
    while !progress.is_complete() {
        ensure_deadline(deadline, phase, "read fixture frame")?;
        let eof = if allow_boundary_eof && progress.offset == 0 {
            "fixture control stream reached EOF between frames"
        } else {
            "fixture control stream closed mid-frame"
        };
        let result = stream.read(&mut bytes[progress.offset..]);
        if matches!(result, Ok(0)) {
            if allow_boundary_eof && progress.offset == 0 {
                return Ok(false);
            }
            return Err(FixtureFailure::new(
                phase,
                FixtureFailureClass::Protocol,
                eof,
            ));
        }
        let step = progress
            .record(result, "read fixture frame", eof)
            .map_err(|error| error.into_fixture_failure(phase))?;
        match step {
            TransferStep::Progress | TransferStep::Interrupted => {},
            TransferStep::WouldBlock => {
                wait_fd(
                    stream,
                    PollFlags::IN,
                    deadline,
                    phase,
                    controller.as_deref_mut(),
                )?;
            },
        }
    }
    Ok(true)
}

pub(super) fn write_exact_deadline(
    stream: &mut UnixStream,
    bytes: &[u8],
    deadline: Instant,
    phase: FixturePhase,
    mut controller: Option<&mut ControllerLink>,
) -> Result<(), FixtureFailure> {
    let mut progress = TransferProgress::new(bytes.len());
    while !progress.is_complete() {
        ensure_deadline(deadline, phase, "write fixture frame")?;
        let step = progress
            .record(
                stream.write(&bytes[progress.offset..]),
                "write fixture frame",
                "fixture control stream made no write progress",
            )
            .map_err(|error| error.into_fixture_failure(phase))?;
        match step {
            TransferStep::Progress | TransferStep::Interrupted => {},
            TransferStep::WouldBlock => {
                wait_fd(
                    stream,
                    PollFlags::OUT,
                    deadline,
                    phase,
                    controller.as_deref_mut(),
                )?;
            },
        }
    }
    Ok(())
}

pub(super) fn ensure_deadline(
    deadline: Instant,
    phase: FixturePhase,
    operation: &str,
) -> Result<(), FixtureFailure> {
    if Instant::now() >= deadline {
        Err(FixtureFailure::new(
            phase,
            FixtureFailureClass::Deadline,
            format!("{operation} reached its absolute deadline"),
        ))
    } else {
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum TransferStep {
    Progress,
    Interrupted,
    WouldBlock,
}

#[derive(Debug)]
pub(super) enum TransferFailure {
    NoProgress(String),
    Io {
        operation: String,
        error: io::Error,
    },
    Overreported {
        operation: String,
        count: usize,
        remaining: usize,
    },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) struct TransferProgress {
    pub(super) offset: usize,
    pub(super) length: usize,
}

pub(super) fn poll_ready(events: PollFlags, interest: PollFlags) -> Result<bool, String> {
    if events.contains(PollFlags::NVAL) {
        return Err("fixture control descriptor became invalid".to_owned());
    }
    Ok(events.intersects(interest | PollFlags::ERR | PollFlags::HUP))
}

pub(super) fn poll_timeout_millis(remaining: Duration) -> Result<i32, String> {
    if remaining.is_zero() {
        return Err("fixture control deadline expired".to_owned());
    }
    let rounded_millis = (remaining.as_nanos().saturating_add(999_999) / 1_000_000)
        .clamp(1, i32::MAX as u128) as i32;
    Ok(rounded_millis)
}

pub(super) fn wait_fd(
    fd: &impl AsFd,
    flags: PollFlags,
    deadline: Instant,
    phase: FixturePhase,
    mut controller: Option<&mut ControllerLink>,
) -> Result<(), FixtureFailure> {
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let rounded_millis = poll_timeout_millis(remaining)
            .map_err(|detail| FixtureFailure::new(phase, FixtureFailureClass::Deadline, detail))?;
        let timeout = Timespec {
            tv_sec: i64::from(rounded_millis / 1000),
            tv_nsec: (i64::from(rounded_millis % 1000) * 1_000_000) as _,
        };
        let (result, target_events, controller_events) = {
            if let Some(stream) = controller.as_ref().and_then(|link| link.stream.as_ref()) {
                let mut fds = [PollFd::new(fd, flags), PollFd::new(stream, PollFlags::IN)];
                let result = poll(&mut fds, Some(&timeout));
                (result, fds[0].revents(), Some(fds[1].revents()))
            } else {
                let mut fds = [PollFd::new(fd, flags)];
                let result = poll(&mut fds, Some(&timeout));
                (result, fds[0].revents(), None)
            }
        };
        match result {
            Err(error) if error == rustix::io::Errno::INTR => continue,
            Err(error) => {
                return Err(FixtureFailure::new(
                    phase,
                    FixtureFailureClass::Io,
                    format!("poll fixture control: {error}"),
                ));
            },
            Ok(0) => continue,
            Ok(_) => {
                if let Some(events) = controller_events
                    && events.intersects(
                        PollFlags::IN | PollFlags::ERR | PollFlags::HUP | PollFlags::NVAL,
                    )
                    && let Some(link) = controller.as_deref_mut()
                {
                    let Some(stream) = link.stream.as_mut() else {
                        continue;
                    };
                    if events.contains(PollFlags::NVAL) {
                        return Err(link.lose(phase, "controller descriptor became invalid"));
                    }
                    let mut byte = [0];
                    match stream.read(&mut byte) {
                        Ok(0) => return Err(link.lose(phase, "controller closed its stream")),
                        Ok(_) => {
                            return Err(link.lose(
                                phase,
                                "controller sent unexpected data during guardian work",
                            ));
                        },
                        Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                            if events.intersects(PollFlags::ERR | PollFlags::HUP) {
                                let socket_error = match rustix::net::sockopt::socket_error(stream)
                                {
                                    Ok(socket_error) => socket_error,
                                    Err(error) => {
                                        return Err(link.lose(
                                            phase,
                                            format!("read controller socket error: {error}"),
                                        ));
                                    },
                                };
                                let detail = match socket_error {
                                    Ok(()) => "controller socket closed while guardian was waiting"
                                        .to_owned(),
                                    Err(error) => format!("controller socket error: {error}"),
                                };
                                return Err(link.lose(phase, detail));
                            }
                        },
                        Err(error) => {
                            return Err(link.lose(
                                phase,
                                format!("read controller stream while waiting: {error}"),
                            ));
                        },
                    }
                }
                if poll_ready(target_events, flags)
                    .map_err(|detail| FixtureFailure::new(phase, FixtureFailureClass::Io, detail))?
                {
                    return Ok(());
                }
            },
        }
    }
}

pub(super) fn accept_deadline(
    listener: &UnixListener,
    deadline: Instant,
    phase: FixturePhase,
    mut controller: Option<&mut ControllerLink>,
) -> Result<UnixStream, FixtureFailure> {
    loop {
        ensure_deadline(deadline, phase, "accept fixture stream")?;
        match listener.accept() {
            Ok((stream, _)) => {
                stream.set_nonblocking(true).map_err(|error| {
                    FixtureFailure::new(
                        phase,
                        FixtureFailureClass::Io,
                        format!("make fixture stream nonblocking: {error}"),
                    )
                })?;
                return Ok(stream);
            },
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                wait_fd(
                    listener,
                    PollFlags::IN,
                    deadline,
                    phase,
                    controller.as_deref_mut(),
                )?;
            },
            Err(error) => {
                return Err(FixtureFailure::new(
                    phase,
                    FixtureFailureClass::Io,
                    format!("accept fixture control: {error}"),
                ));
            },
        }
    }
}

impl TransferFailure {
    pub(super) fn message(&self) -> String {
        match self {
            Self::NoProgress(detail) => detail.clone(),
            Self::Io { operation, error } => format!("{operation}: {error}"),
            Self::Overreported {
                operation,
                count,
                remaining,
            } => format!("{operation} reported {count} bytes with only {remaining} remaining"),
        }
    }

    pub(super) fn into_fixture_failure(self, phase: FixturePhase) -> FixtureFailure {
        let class = match &self {
            Self::NoProgress(_) => FixtureFailureClass::Transport,
            Self::Io { .. } => FixtureFailureClass::Io,
            Self::Overreported { .. } => FixtureFailureClass::Protocol,
        };
        FixtureFailure::new(phase, class, self.message())
    }
}

impl TransferProgress {
    pub(super) fn new(length: usize) -> Self {
        Self { offset: 0, length }
    }

    pub(super) fn is_complete(self) -> bool {
        self.offset == self.length
    }

    pub(super) fn record(
        &mut self,
        result: io::Result<usize>,
        operation: &str,
        zero_progress: &str,
    ) -> Result<TransferStep, TransferFailure> {
        match result {
            Ok(0) => Err(TransferFailure::NoProgress(zero_progress.to_owned())),
            Ok(count) if count <= self.length - self.offset => {
                self.offset += count;
                Ok(TransferStep::Progress)
            },
            Ok(count) => Err(TransferFailure::Overreported {
                operation: operation.to_owned(),
                count,
                remaining: self.length - self.offset,
            }),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {
                Ok(TransferStep::Interrupted)
            },
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(TransferStep::WouldBlock),
            Err(error) => Err(TransferFailure::Io {
                operation: operation.to_owned(),
                error,
            }),
        }
    }
}
