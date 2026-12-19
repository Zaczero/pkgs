use std::path::PathBuf;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LinkPlanError {
    EmptyOutputPath,
    NoObjectInputs,
    EmptyStartupEntry,
    StartupForNonExecutable,
    NonLinkOutput,
    StaticArchiveInputs,
    StaticArchiveArguments,
}

/// Which tool source was searched, not which other sources might have worked.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ToolSearchSource {
    /// Normal host tool discovery, independent of an installed distribution.
    Host,
    EnvironmentOverride {
        variable: &'static str,
        command: PathBuf,
    },
    /// An executable supplied in the compiler distribution's bin directory.
    Distribution,
    /// An existing local entry that prevents external discovery.
    DistributionBinEntry,
    /// A desktop distribution that expects a host LLVM installation.
    DistributionExternal,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LinkError {
    Cancelled,
    WithCleanup {
        primary: Box<LinkError>,
        cleanup: Box<crate::FileCustodyReport>,
    },
    FinishedObserverFailure {
        primary: Box<LinkError>,
        message: String,
    },
    InvalidPlan(LinkPlanError),
    ResponseFile {
        path: PathBuf,
        message: String,
    },
    ToolNotFound {
        tool: String,
        searched: Vec<PathBuf>,
        source: ToolSearchSource,
    },
    Spawn {
        tool: String,
        message: String,
    },
    HostCompilerSpawn {
        tool: String,
        command: String,
        message: String,
    },
    HostCompilerFailed {
        tool: String,
        input: String,
        status: std::process::ExitStatus,
        command: String,
        stderr: String,
    },
    /// Keep the retained output even when a cause matches a source site.
    Failed {
        tool: String,
        command: String,
        stderr: String,
    },
    MissingOutput(PathBuf),
    MissingCompilerInput {
        compiler: PathBuf,
        name: String,
        reported: PathBuf,
    },
    MissingArchive {
        layout: Option<jai_base::DistributionLayout>,
        kind: &'static str,
        searched: Vec<PathBuf>,
    },
    MissingTargetArchive {
        target: jai_semantic_model::Target,
        kind: &'static str,
    },
    TargetRuntimeEnvironment(crate::RuntimeEnvironmentError),
    RuntimeArchiveIdentity {
        archive: PathBuf,
        expected: String,
        actual: Option<String>,
    },
    RuntimeSourceIdentity {
        archive: PathBuf,
        expected: String,
        actual: Option<String>,
        target: jai_semantic_model::Target,
        layout: jai_base::DistributionLayout,
    },
    /// The selected runtime archive could not be read or its identity decoded.
    RuntimeArchiveRead {
        archive: PathBuf,
        kind: std::io::ErrorKind,
        raw_os_error: Option<i32>,
        message: String,
    },
    /// A driver-side operation failed while running a link tool. The operation
    /// label is stable; the message remains presentation detail.
    Driver {
        operation: &'static str,
        message: String,
    },
    Target(String),
    Snapshot(crate::snapshot::SnapshotPublicationError),
}

impl LinkPlanError {
    pub fn message(self) -> &'static str {
        match self {
            Self::EmptyOutputPath => "link output path is empty",
            Self::NoObjectInputs => "link plan has no object inputs",
            Self::EmptyStartupEntry => "startup entry symbol is empty",
            Self::StartupForNonExecutable => "this output kind cannot specify startup",
            Self::NonLinkOutput => "LLVM and no-link outputs do not accept a link plan",
            Self::StaticArchiveInputs => {
                "static archive cannot contain linker search paths, libraries, archive inputs, or raw linker arguments"
            },
            Self::StaticArchiveArguments => {
                "static archives use the archive tool, not ld.lld arguments"
            },
        }
    }
}

/// Exact LLD input names we can match to Jai declarations. The raw report
/// remains authoritative for unrecognized diagnostics and reference details.
#[derive(Clone, Copy, Debug)]
pub enum LinkerCause<'a> {
    UndefinedSymbol(&'a str),
    MissingLibrary(&'a str),
    MissingFile(&'a std::path::Path),
}

impl LinkError {
    pub fn primary(&self) -> &Self {
        match self {
            Self::WithCleanup { primary, .. } | Self::FinishedObserverFailure { primary, .. } => {
                primary.primary()
            },
            other => other,
        }
    }

    pub fn cleanup(&self) -> Option<&crate::FileCustodyReport> {
        match self {
            Self::WithCleanup { cleanup, .. } => Some(cleanup.as_ref()),
            Self::FinishedObserverFailure { primary, .. } => primary.cleanup(),
            _ => None,
        }
    }

    pub fn finished_observer_failure(&self) -> Option<&str> {
        match self {
            Self::FinishedObserverFailure { message, .. } => Some(message),
            Self::WithCleanup { primary, .. } => primary.finished_observer_failure(),
            _ => None,
        }
    }

    pub fn with_cleanup(self, cleanup: crate::FileCustodyReport) -> Self {
        if cleanup.is_empty() {
            return self;
        }
        let (primary, cleanup) = match self {
            Self::WithCleanup {
                primary,
                cleanup: existing,
            } => (primary, (*existing).merge(cleanup)),
            other => (Box::new(other), cleanup),
        };
        Self::WithCleanup {
            primary,
            cleanup: Box::new(cleanup),
        }
    }

    /// Recovery for a discovery miss. An inspection or spawn failure is not
    /// evidence that this tool is missing.
    pub fn missing_tool_help(&self) -> Option<String> {
        let Self::ToolNotFound { tool, source, .. } = self.primary() else {
            return None;
        };
        Some(match source {
            ToolSearchSource::Host => format!(
                "put the directory containing `{tool}` on `PATH`; install the tool if needed"
            ),
            ToolSearchSource::EnvironmentOverride { variable, .. } => {
                format!("correct `{variable}` or unset it to use the default tool selection")
            },
            ToolSearchSource::Distribution => {
                format!("restore `bin/{tool}` from the same compiler distribution")
            },
            ToolSearchSource::DistributionBinEntry => {
                format!(
                    "repair the existing `bin/{tool}` entry; it takes precedence over host LLVM"
                )
            },
            ToolSearchSource::DistributionExternal => format!(
                "put the directory containing `{tool}` on `PATH` as an absolute path; install the host LLVM tool if needed"
            ),
        })
    }

    pub fn message(&self) -> String {
        match self {
            Self::Cancelled => "link tool work was cancelled".into(),
            Self::WithCleanup { primary, .. } | Self::FinishedObserverFailure { primary, .. } => {
                primary.message()
            },
            Self::InvalidPlan(reason) => reason.message().into(),
            Self::ResponseFile { path, message } => format!(
                "cannot write linker response file {}: {message}",
                path.display()
            ),
            Self::ToolNotFound {
                tool,
                searched,
                source,
            } => {
                let requested = match source {
                    ToolSearchSource::EnvironmentOverride { variable, command } => {
                        format!("{command:?} selected by `{variable}`")
                    },
                    _ => format!("`{tool}`"),
                };
                if searched.is_empty() {
                    format!(
                        "linker tool {requested} was not found; no candidate paths were searched"
                    )
                } else {
                    let searched = searched
                        .iter()
                        .map(|path| format!("{path:?}"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!("linker tool {requested} was not found; searched: {searched}")
                }
            },
            Self::Spawn { tool, message } => {
                format!("cannot start linker tool `{tool}`: {message}")
            },
            Self::HostCompilerSpawn { tool, message, .. } => format!(
                "cannot start host C compiler `{tool}`: {message}; install a host C development kit (build-essential on Debian/Ubuntu, gcc on Fedora and Arch) or set `CC` to a working C compiler"
            ),
            Self::HostCompilerFailed {
                tool,
                input,
                status,
                ..
            } => {
                let outcome = match status.code() {
                    Some(code) => format!("exited with status {code}"),
                    None => format!("terminated by {status}"),
                };
                format!("host C compiler `{tool}` {outcome} while locating `{input}`")
            },
            Self::Failed { tool, stderr, .. } => {
                if let Some(message) = crate::coff::sdk_diagnostic(stderr) {
                    return message;
                }
                match self.linker_causes().next() {
                    Some(LinkerCause::UndefinedSymbol(symbol)) => {
                        return format!("undefined symbol `{symbol}` when linking");
                    },
                    Some(LinkerCause::MissingLibrary(lib)) => {
                        return format!("cannot find system library `-l{lib}`");
                    },
                    Some(LinkerCause::MissingFile(path)) => {
                        return format!("cannot open `{}` when linking", path.display());
                    },
                    None => {},
                }
                let executable = std::path::Path::new(tool)
                    .file_name()
                    .and_then(|s| s.to_str())
                    .unwrap_or(tool);
                format!("linking failed with `{executable}`")
            },
            Self::MissingOutput(path) => {
                format!("linker did not produce output `{}`", path.display())
            },
            Self::MissingCompilerInput {
                compiler,
                name,
                reported,
            } => {
                let package = if name.starts_with("libgcc") {
                    "GCC runtime development files"
                } else {
                    "glibc development files"
                };
                format!(
                    "C compiler `{}` found no file for `-print-file-name={name}` (returned `{}`); install the {package} or set CC to a compiler that can locate them",
                    compiler.display(),
                    reported.display(),
                )
            },
            Self::MissingArchive { kind, searched, .. } => {
                if searched.is_empty() {
                    return format!("no {kind} archive configured");
                }
                let paths = searched
                    .iter()
                    .map(|path| format!("`{}`", path.display()))
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("missing {kind} archive: {paths}")
            },
            Self::MissingTargetArchive { target, kind } => format!(
                "target `{}` has no `{kind}` runtime archive receipt",
                target.name()
            ),
            Self::TargetRuntimeEnvironment(error) => error.to_string(),
            Self::RuntimeArchiveIdentity {
                archive,
                expected,
                actual,
            } => format!(
                "runtime archive `{}` has identity {:?}, expected `{expected}`",
                archive.display(),
                actual
            ),
            Self::RuntimeSourceIdentity {
                archive,
                expected,
                actual,
                target,
                layout,
            } => format!(
                "runtime input `{}` has source identity {}, but this compiler expects `{expected}`; {}",
                archive.display(),
                actual.as_deref().unwrap_or("<missing>"),
                crate::runtime_archives::runtime_setup(*target, *layout)
            ),
            Self::RuntimeArchiveRead {
                archive, message, ..
            } => format!(
                "cannot read runtime archive identity from `{}`: {message}",
                archive.display()
            ),
            Self::Driver { operation, message } => format!("{operation}: {message}"),
            Self::Target(message) => message.clone(),
            Self::Snapshot(error) => error.to_string(),
        }
    }

    pub fn identity(&self) -> jai_base::DiagnosticIdentity {
        jai_base::DiagnosticIdentity::from_kind(match self {
            Self::Cancelled => jai_base::DiagnosticIdentityKind::JaiLinkDriver,
            Self::WithCleanup { primary, .. } | Self::FinishedObserverFailure { primary, .. } => {
                return primary.identity();
            },
            Self::InvalidPlan(_) => jai_base::DiagnosticIdentityKind::JaiLinkInvalidPlan,
            Self::ResponseFile { .. } => jai_base::DiagnosticIdentityKind::JaiLinkResponseFile,
            Self::ToolNotFound { .. } => jai_base::DiagnosticIdentityKind::JaiLinkToolNotFound,
            Self::Spawn { .. } | Self::HostCompilerSpawn { .. } => {
                jai_base::DiagnosticIdentityKind::JaiLinkSpawn
            },
            Self::Failed { .. } | Self::HostCompilerFailed { .. } => {
                jai_base::DiagnosticIdentityKind::JaiLinkFailed
            },
            Self::MissingOutput(_) => jai_base::DiagnosticIdentityKind::JaiLinkMissingOutput,
            Self::MissingCompilerInput { .. } | Self::MissingArchive { .. } => {
                jai_base::DiagnosticIdentityKind::JaiLinkMissingArchive
            },
            Self::MissingTargetArchive { .. } => {
                jai_base::DiagnosticIdentityKind::JaiLinkMissingArchive
            },
            Self::TargetRuntimeEnvironment(_) => {
                jai_base::DiagnosticIdentityKind::JaiLinkMissingArchive
            },
            Self::RuntimeArchiveIdentity { .. } | Self::RuntimeSourceIdentity { .. } => {
                jai_base::DiagnosticIdentityKind::JaiLinkRuntimeArchiveIdentity
            },
            Self::RuntimeArchiveRead { .. } => jai_base::DiagnosticIdentityKind::JaiLinkDriver,
            Self::Driver { .. } => jai_base::DiagnosticIdentityKind::JaiLinkDriver,
            Self::Target(_) => jai_base::DiagnosticIdentityKind::JaiLinkTarget,
            Self::Snapshot(_) => jai_base::DiagnosticIdentityKind::JaiLinkDriver,
        })
    }

    pub fn arguments(&self) -> Vec<jai_base::DiagnosticArgument> {
        match self {
            Self::Cancelled => vec![jai_base::DiagnosticArgument::operation(
                "cancel link tool work",
            )],
            Self::WithCleanup { primary, .. } | Self::FinishedObserverFailure { primary, .. } => {
                primary.arguments()
            },
            Self::InvalidPlan(reason) => {
                vec![jai_base::DiagnosticArgument::operation(reason.message())]
            },
            Self::ResponseFile { path, .. } => vec![jai_base::DiagnosticArgument::path(
                path.display().to_string(),
            )],
            Self::ToolNotFound { tool, searched, .. } => {
                let mut arguments = vec![
                    jai_base::DiagnosticArgument::operation(tool.clone()),
                    jai_base::DiagnosticArgument::count(searched.len() as u64),
                ];
                arguments.extend(
                    searched
                        .iter()
                        .map(|path| jai_base::DiagnosticArgument::path(path.display().to_string())),
                );
                arguments
            },
            Self::Spawn { tool, .. } | Self::HostCompilerSpawn { tool, .. } => {
                vec![jai_base::DiagnosticArgument::operation(tool.clone())]
            },
            Self::Failed {
                tool,
                command,
                stderr,
            }
            | Self::HostCompilerFailed {
                tool,
                command,
                stderr,
                ..
            } => vec![
                jai_base::DiagnosticArgument::operation(tool.clone()),
                jai_base::DiagnosticArgument::operation(command.clone()),
                jai_base::DiagnosticArgument::text(stderr.clone()),
            ],
            Self::MissingOutput(path) => vec![jai_base::DiagnosticArgument::path(
                path.display().to_string(),
            )],
            Self::MissingCompilerInput {
                compiler,
                name,
                reported,
            } => vec![
                jai_base::DiagnosticArgument::path(compiler.display().to_string()),
                jai_base::DiagnosticArgument::name(name.clone()),
                jai_base::DiagnosticArgument::path(reported.display().to_string()),
            ],
            Self::MissingArchive { kind, searched, .. } => {
                let mut arguments = vec![
                    jai_base::DiagnosticArgument::name(*kind),
                    jai_base::DiagnosticArgument::count(searched.len() as u64),
                ];
                arguments.extend(
                    searched
                        .iter()
                        .map(|path| jai_base::DiagnosticArgument::path(path.display().to_string())),
                );
                arguments
            },
            Self::MissingTargetArchive { target, kind } => vec![
                jai_base::DiagnosticArgument::name(target.name()),
                jai_base::DiagnosticArgument::operation(*kind),
            ],
            Self::RuntimeArchiveIdentity {
                archive,
                expected,
                actual,
            }
            | Self::RuntimeSourceIdentity {
                archive,
                expected,
                actual,
                ..
            } => vec![
                jai_base::DiagnosticArgument::path(archive.display().to_string()),
                jai_base::DiagnosticArgument::name(expected.clone()),
                jai_base::DiagnosticArgument::name(
                    actual.clone().unwrap_or_else(|| "<unknown>".into()),
                ),
            ],
            Self::RuntimeArchiveRead { archive, .. } => vec![
                jai_base::DiagnosticArgument::operation("read runtime archive identity"),
                jai_base::DiagnosticArgument::path(archive.display().to_string()),
            ],
            Self::Driver { operation, .. } => {
                vec![jai_base::DiagnosticArgument::operation(*operation)]
            },
            Self::Target(message) => vec![jai_base::DiagnosticArgument::text(message.clone())],
            Self::TargetRuntimeEnvironment(error) => match error {
                crate::RuntimeEnvironmentError::Missing {
                    directory, message, ..
                } => vec![
                    jai_base::DiagnosticArgument::path(directory.display().to_string()),
                    jai_base::DiagnosticArgument::text(message.clone()),
                ],
                crate::RuntimeEnvironmentError::Invalid { path, message, .. } => vec![
                    jai_base::DiagnosticArgument::path(path.display().to_string()),
                    jai_base::DiagnosticArgument::text(message.clone()),
                ],
                crate::RuntimeEnvironmentError::InvalidSysroot { path, message } => vec![
                    jai_base::DiagnosticArgument::path(path.display().to_string()),
                    jai_base::DiagnosticArgument::text(message.clone()),
                ],
                crate::RuntimeEnvironmentError::Stale {
                    directory,
                    recorded,
                    current,
                    ..
                } => vec![
                    jai_base::DiagnosticArgument::path(directory.display().to_string()),
                    jai_base::DiagnosticArgument::name(recorded.clone()),
                    jai_base::DiagnosticArgument::name(current.clone()),
                ],
            },
            Self::Snapshot(error) => error.arguments(),
        }
    }

    /// LLD's retained error lines, without the tool prefix. `stderr` also
    /// includes unrecognized output and an omitted-byte count on truncation.
    pub fn linker_causes(&self) -> impl Iterator<Item = LinkerCause<'_>> {
        let output = match self.primary() {
            Self::Failed { stderr, .. } => stderr.as_str(),
            _ => "",
        };
        output.lines().filter_map(|line| {
            let (_, cause) = line.split_once("error: ")?;
            let cause = cause.trim();
            if let Some(symbol) = cause.strip_prefix("undefined symbol: ") {
                Some(LinkerCause::UndefinedSymbol(symbol))
            } else if let Some(name) = cause.strip_prefix("unable to find library -l") {
                Some(LinkerCause::MissingLibrary(name))
            } else {
                let path = cause
                    .strip_prefix("cannot open ")?
                    .strip_suffix(": No such file or directory")?;
                Some(LinkerCause::MissingFile(std::path::Path::new(path)))
            }
        })
    }

    pub fn stderr(&self) -> Option<&str> {
        match self {
            Self::WithCleanup { primary, .. } | Self::FinishedObserverFailure { primary, .. } => {
                primary.stderr()
            },
            Self::Failed { stderr, .. } | Self::HostCompilerFailed { stderr, .. } => Some(stderr),
            _ => None,
        }
    }
}
