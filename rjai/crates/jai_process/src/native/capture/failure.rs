use super::*;

/// The operation that first failed while preparing, using, or observing a child.
///
/// Cleanup details retain their own operations and do not replace the primary
/// operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NativeChildOperation {
    /// Configure process-group and subreaper behavior before spawning.
    Prepare,
    /// Start the operating-system process.
    Spawn,
    /// Set up or write the child's requested stdin.
    Stdin,
    /// Set up or observe the child's captured output and exit.
    Observe,
}

/// A captured output stream.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum NativeChildStream {
    /// The child's standard input.
    Stdin,
    /// The child's standard output.
    Stdout,
    /// The child's standard error.
    Stderr,
}

/// The operation phrase that accompanies an I/O cause in its display.
#[derive(Debug)]
pub enum NativeChildIoContext {
    /// Display only the underlying I/O error.
    Unadorned,
    /// Spawning the named command failed.
    CommandSpawn(PathBuf),
    /// Child-subreaper setup failed.
    EnableChildSubreaper,
    /// The stdout reader could not be started.
    SpawnStdoutReader,
    /// The stderr reader could not be started.
    SpawnStderrReader,
    /// The child waiter could not be started.
    SpawnChildWaiter,
    /// The stdin writer could not be started.
    SpawnStdinWriter,
    /// Writing the requested stdin failed.
    WriteStdin,
    /// Reading stdout failed.
    ReadStdout,
    /// Reading stderr failed.
    ReadStderr,
    /// Observing the direct child exit failed.
    ObserveChildExit,
    /// Reaping the direct child failed.
    ReapChild,
    /// Terminating the process group failed.
    TerminateProcessGroup,
    /// Reaping the process group failed.
    ReapProcessGroup,
}

/// The typed initiating cause of a native-child operation failure.
#[derive(Debug, thiserror::Error)]
pub enum NativeChildCause {
    /// An operating-system I/O error and its operation-specific display context.
    #[error("{}", .context.display_source(.source))]
    Io {
        /// The original operating-system error.
        source: io::Error,
        /// The I/O site that supplies context when rendering the source.
        context: NativeChildIoContext,
    },
    /// The shared operation deadline expired.
    #[error("timeout after {duration:?}")]
    TimedOut {
        /// The configured deadline interval.
        duration: Duration,
    },
    /// A capture worker panicked.
    #[error("{0}")]
    WorkerPanicked(String),
    /// A cleanup operation failed.
    #[error("{0}")]
    CleanupFailure(String),
    /// Capture began without an installed child.
    #[error("native child was not installed after spawn")]
    ChildNotInstalled,
    /// Capture was requested after the child had already been cleaned up.
    #[error("child was already cleaned up")]
    ChildAlreadyCleanedUp,
    /// A requested child pipe was not configured.
    #[error("child {} was not piped", .0.as_str())]
    PipeNotPiped(NativeChildStream),
    /// Captured output exceeded the fixed output bound.
    #[error("{} exceeded {limit} byte output bound", .stream.as_str())]
    OutputLimitExceeded {
        /// The stream that exceeded its bound.
        stream: NativeChildStream,
        /// The output bound in bytes.
        limit: usize,
    },
    /// `waitid` returned no status for the direct child.
    #[error("child exit observation returned no status")]
    ChildExitStatusUnavailable,
    /// All capture event senders disappeared before completion.
    #[error("capture event channel disconnected")]
    CaptureEventChannelDisconnected,
    /// The direct child wait did not produce an exit status.
    #[error("process status was not reaped")]
    ChildStatusNotReaped,
    /// The capture receipt could not reserve storage for a consuming wait.
    #[error("{0}")]
    WaitEvidenceUnavailable(String),
    /// The host does not implement native process-group capture.
    #[error("unsupported platform for native process groups")]
    UnsupportedPlatform,
    /// Group wait reported no status while the group was expected to drain.
    #[error("cannot reap native process group: waitid returned no status")]
    ProcessGroupWaitReturnedNoStatus,
}

/// One typed operation and its initiating cause.
#[derive(Debug)]
pub struct NativeChildFailureDetail {
    operation: NativeChildOperation,
    label: String,
    cause: NativeChildCause,
}

/// A typed error-kind value for an observation crossing the fixture process boundary.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum NativeChildIoErrorKindFacts {
    BrokenPipe,
    NotFound,
    Other,
    OtherKind(String),
}

/// A typed projection of a failure cause for fixture observations.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum NativeChildCauseFacts {
    Io {
        error_kind: NativeChildIoErrorKindFacts,
    },
    TimedOut {
        duration: Duration,
    },
    WorkerPanicked,
    CleanupFailure,
    ChildNotInstalled,
    ChildAlreadyCleanedUp,
    PipeNotPiped(NativeChildStream),
    OutputLimitExceeded {
        stream: NativeChildStream,
        limit: usize,
    },
    ChildExitStatusUnavailable,
    CaptureEventChannelDisconnected,
    ChildStatusNotReaped,
    WaitEvidenceUnavailable,
    UnsupportedPlatform,
    ProcessGroupWaitReturnedNoStatus,
}

/// Typed operation and cause facts for one primary or cleanup failure.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeChildFailureDetailFacts {
    pub operation: NativeChildOperation,
    pub label: String,
    pub cause: NativeChildCauseFacts,
}

/// Typed primary and ordered cleanup facts for a fixture observation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NativeChildFailureFacts {
    pub primary: NativeChildFailureDetailFacts,
    pub cleanup: Vec<NativeChildFailureDetailFacts>,
}

/// A native-child failure retaining its initiating cause and cleanup details.
#[derive(Debug)]
pub struct NativeChildFailure {
    primary: NativeChildFailureDetail,
    cleanup: Vec<NativeChildFailureDetail>,
}

impl fmt::Display for NativeChildOperation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::Prepare => "prepare native child",
            Self::Spawn => "spawn native child",
            Self::Stdin => "write native child stdin",
            Self::Observe => "observe native child",
        })
    }
}

impl NativeChildIoContext {
    fn display_source<'a>(&'a self, source: &'a io::Error) -> impl fmt::Display + 'a {
        fmt::from_fn(move |formatter| {
            if let Self::CommandSpawn(program) = self {
                return write!(formatter, "spawn {}: {source}", program.display());
            }
            match self.phrase() {
                Some(phrase) => write!(formatter, "{phrase}: {source}"),
                None => write!(formatter, "{source}"),
            }
        })
    }

    fn phrase(&self) -> Option<&'static str> {
        match self {
            Self::Unadorned => None,
            Self::CommandSpawn(_) => None,
            Self::EnableChildSubreaper => Some("cannot enable child subreaper"),
            Self::SpawnStdoutReader => Some("cannot spawn stdout reader"),
            Self::SpawnStderrReader => Some("cannot spawn stderr reader"),
            Self::SpawnChildWaiter => Some("cannot spawn child waiter"),
            Self::SpawnStdinWriter => Some("cannot spawn stdin writer"),
            Self::WriteStdin => Some("stdin write failed"),
            Self::ReadStdout => Some("stdout reader failed"),
            Self::ReadStderr => Some("stderr reader failed"),
            Self::ObserveChildExit => Some("cannot observe child exit"),
            Self::ReapChild => Some("cannot reap child"),
            Self::TerminateProcessGroup => Some("cannot terminate native process group"),
            Self::ReapProcessGroup => Some("cannot reap native process group"),
        }
    }
}

impl NativeChildStream {
    fn as_str(self) -> &'static str {
        match self {
            Self::Stdin => "stdin",
            Self::Stdout => "stdout",
            Self::Stderr => "stderr",
        }
    }
}

impl NativeChildFailureDetail {
    pub(super) fn new(
        operation: NativeChildOperation,
        label: impl Into<String>,
        cause: NativeChildCause,
    ) -> Self {
        Self {
            operation,
            label: label.into(),
            cause,
        }
    }

    /// Returns the operation that failed.
    pub fn operation(&self) -> NativeChildOperation {
        self.operation
    }

    /// Returns the diagnostic label associated with the operation.
    pub fn label(&self) -> &str {
        &self.label
    }

    /// Returns the typed cause.
    pub fn cause(&self) -> &NativeChildCause {
        &self.cause
    }
}

impl fmt::Display for NativeChildFailureDetail {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if !self.label.is_empty() {
            write!(formatter, "{}: ", self.label)?;
        }
        write!(formatter, "{} failed: {}", self.operation, self.cause)
    }
}

impl From<io::ErrorKind> for NativeChildIoErrorKindFacts {
    fn from(kind: io::ErrorKind) -> Self {
        match kind {
            io::ErrorKind::BrokenPipe => Self::BrokenPipe,
            io::ErrorKind::NotFound => Self::NotFound,
            io::ErrorKind::Other => Self::Other,
            kind => Self::OtherKind(format!("{kind:?}")),
        }
    }
}

impl From<&NativeChildCause> for NativeChildCauseFacts {
    fn from(cause: &NativeChildCause) -> Self {
        match cause {
            NativeChildCause::Io { source, .. } => Self::Io {
                error_kind: source.kind().into(),
            },
            NativeChildCause::TimedOut { duration } => Self::TimedOut {
                duration: *duration,
            },
            NativeChildCause::WorkerPanicked(_) => Self::WorkerPanicked,
            NativeChildCause::CleanupFailure(_) => Self::CleanupFailure,
            NativeChildCause::ChildNotInstalled => Self::ChildNotInstalled,
            NativeChildCause::ChildAlreadyCleanedUp => Self::ChildAlreadyCleanedUp,
            NativeChildCause::PipeNotPiped(stream) => Self::PipeNotPiped(*stream),
            NativeChildCause::OutputLimitExceeded { stream, limit } => Self::OutputLimitExceeded {
                stream: *stream,
                limit: *limit,
            },
            NativeChildCause::ChildExitStatusUnavailable => Self::ChildExitStatusUnavailable,
            NativeChildCause::CaptureEventChannelDisconnected => {
                Self::CaptureEventChannelDisconnected
            },
            NativeChildCause::ChildStatusNotReaped => Self::ChildStatusNotReaped,
            NativeChildCause::WaitEvidenceUnavailable(_) => Self::WaitEvidenceUnavailable,
            NativeChildCause::UnsupportedPlatform => Self::UnsupportedPlatform,
            NativeChildCause::ProcessGroupWaitReturnedNoStatus => {
                Self::ProcessGroupWaitReturnedNoStatus
            },
        }
    }
}

impl From<&NativeChildFailureDetail> for NativeChildFailureDetailFacts {
    fn from(detail: &NativeChildFailureDetail) -> Self {
        Self {
            operation: detail.operation,
            label: detail.label.clone(),
            cause: (&detail.cause).into(),
        }
    }
}

impl NativeChildFailure {
    pub(super) fn new(
        operation: NativeChildOperation,
        label: impl Into<String>,
        cause: NativeChildCause,
    ) -> Self {
        Self {
            primary: NativeChildFailureDetail::new(operation, label, cause),
            cleanup: Vec::new(),
        }
    }

    /// Returns the operation that initiated this failure.
    pub fn operation(&self) -> NativeChildOperation {
        self.primary.operation()
    }

    /// Returns the diagnostic label associated with this capture.
    pub fn label(&self) -> &str {
        self.primary.label()
    }

    /// Returns the typed initiating cause.
    pub fn cause(&self) -> &NativeChildCause {
        self.primary.cause()
    }

    /// Returns the operating-system error kind when the cause is I/O.
    pub fn io_error_kind(&self) -> Option<io::ErrorKind> {
        match self.cause() {
            NativeChildCause::Io { source, .. } => Some(source.kind()),
            _ => None,
        }
    }

    /// Returns typed cleanup failures in the order they occurred.
    pub fn cleanup(&self) -> &[NativeChildFailureDetail] {
        &self.cleanup
    }

    /// Returns typed primary and cleanup facts for a fixture observation.
    pub fn facts(&self) -> NativeChildFailureFacts {
        NativeChildFailureFacts {
            primary: NativeChildFailureDetailFacts {
                operation: self.primary.operation,
                label: self.primary.label.clone(),
                cause: (&self.primary.cause).into(),
            },
            cleanup: self.cleanup.iter().map(Into::into).collect(),
        }
    }

    pub(super) fn append_cleanup(&mut self, detail: NativeChildFailureDetail) {
        self.cleanup.push(detail);
    }
}

impl fmt::Display for NativeChildFailure {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.primary)?;
        for cleanup in &self.cleanup {
            write!(formatter, "; cleanup: {cleanup}")?;
        }
        Ok(())
    }
}

impl Error for NativeChildFailure {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        // Keep the original I/O error as the immediate cause.
        self.cause().source()
    }
}
