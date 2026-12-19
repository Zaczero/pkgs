//! Typed native build failures and their projection into driver diagnostics.

use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NativeContextFrame {
    Entry {
        name: String,
    },
    Function {
        name: String,
    },
    Target {
        triple: String,
    },
    Operation {
        name: String,
    },
    Cooccurrence {
        operation: &'static str,
        error: Box<NativeBuildError>,
    },
    ForeignSymbol {
        symbol: String,
        file: jai_base::FileId,
        range: jai_base::TextRange,
    },
    LinkInput {
        name: String,
    },
    Library {
        name: String,
        file: jai_base::FileId,
        range: jai_base::TextRange,
    },
}

impl NativeContextFrame {
    pub(super) fn library(library: &LibraryRequirement) -> Self {
        let name = library
            .spec
            .as_ref()
            .map_or_else(|| library.identity.to_string(), |spec| spec.name.clone());
        Self::Library {
            name,
            file: library.file,
            range: library.span,
        }
    }

    /// Match the exact linker spelling, not all libraries on the command line.
    pub(super) fn for_linker_cause(
        library: &LibraryRequirement,
        cause: jai_link::LinkerCause<'_>,
    ) -> Option<Self> {
        use jai_link::LinkerCause;
        use jai_semantic_model::LinkerLibraryIdentity as L;
        use jai_semantic_model::ResolvedLibraryRequest::External;

        let matched = match (cause, &library.identity) {
            (LinkerCause::UndefinedSymbol(symbol), _) => {
                return Some(match library.symbols.get(symbol)? {
                    Some(site) => Self::ForeignSymbol {
                        symbol: symbol.to_owned(),
                        file: site.file,
                        range: site.span,
                    },
                    None => Self::library(library),
                });
            },
            (LinkerCause::MissingLibrary(name), External(L::LogicalName(raw))) => {
                super::link::normalize_link_library_name(raw).as_deref() == Some(name)
            },
            (LinkerCause::MissingLibrary(name), External(L::SystemFilename(file))) => {
                name.strip_prefix(':') == Some(file.as_str())
            },
            (
                LinkerCause::MissingFile(missing),
                External(L::Path(path) | L::PreferArchive(path)),
            ) => missing == path,
            _ => false,
        };
        matched.then(|| Self::library(library))
    }

    fn source_site(&self) -> Option<(jai_base::FileId, jai_base::TextRange)> {
        match self {
            Self::Library { file, range, .. } | Self::ForeignSymbol { file, range, .. } => {
                Some((*file, *range))
            },
            _ => None,
        }
    }

    fn message(&self) -> String {
        match self {
            Self::Entry { name } => format!("entry `{name}`"),
            Self::Function { name } => format!("procedure `{name}`"),
            Self::Target { triple } => format!("target `{triple}`"),
            Self::Operation { name } => name.clone(),
            Self::Cooccurrence { operation, error } => format!(
                "additionally could not {operation}: {}",
                error.rendered_message()
            ),
            Self::ForeignSymbol { symbol, .. } => {
                format!("foreign symbol `{symbol}` declared here")
            },
            Self::LinkInput { name } => format!("link input `{name}`"),
            Self::Library { name, .. } => format!("library `{name}` declared here"),
        }
    }

    fn arguments(&self) -> Vec<jai_base::DiagnosticArgument> {
        match self {
            Self::Entry { name } => vec![jai_base::DiagnosticArgument::name(name.clone())],
            Self::Function { name } => vec![jai_base::DiagnosticArgument::name(name.clone())],
            Self::Target { triple } => vec![jai_base::DiagnosticArgument::name(triple.clone())],
            Self::Operation { name } => vec![jai_base::DiagnosticArgument::operation(name.clone())],
            Self::Cooccurrence { operation, error } => {
                let mut arguments = vec![jai_base::DiagnosticArgument::operation(*operation)];
                arguments.extend(error.diagnostic_arguments());
                arguments
            },
            Self::ForeignSymbol { symbol, .. } => {
                vec![jai_base::DiagnosticArgument::name(symbol.clone())]
            },
            Self::LinkInput { name } | Self::Library { name, .. } => {
                vec![jai_base::DiagnosticArgument::name(name.clone())]
            },
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeFailure<E> {
    pub error: Box<E>,
    pub context: Vec<NativeContextFrame>,
}

impl<E> NativeFailure<E> {
    pub fn new(error: E) -> Self {
        Self {
            error: Box::new(error),
            context: Vec::new(),
        }
    }

    pub fn with_context(mut self, context: NativeContextFrame) -> Self {
        self.context.push(context);
        self
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NativeUnsupportedOperation {
    UnavailableBackend,
    EmptyObjectFragments,
}

impl NativeUnsupportedOperation {
    fn identity_kind(self) -> jai_base::DiagnosticIdentityKind {
        match self {
            Self::UnavailableBackend => {
                jai_base::DiagnosticIdentityKind::JaiDriverNativeUnavailableBackend
            },
            Self::EmptyObjectFragments => {
                jai_base::DiagnosticIdentityKind::JaiDriverNativeEmptyObjectFragments
            },
        }
    }
}

impl NativeUnsupportedOperation {
    fn message(self) -> &'static str {
        match self {
            Self::UnavailableBackend => {
                "backend X64 is unavailable in this release; set backend to LLVM"
            },
            Self::EmptyObjectFragments => "object output has no object fragments",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NativeBuildError {
    Codegen(NativeFailure<jai_codegen_llvm::CodegenError>),
    Link(NativeFailure<jai_link::LinkError>),
    UnsupportedOperation {
        operation: NativeUnsupportedOperation,
        context: Vec<NativeContextFrame>,
    },
    Io {
        path: PathBuf,
        message: String,
    },
}

impl NativeBuildError {
    pub(super) fn codegen(error: jai_codegen_llvm::CodegenError) -> Self {
        Self::Codegen(NativeFailure::new(error))
    }
    pub(super) fn link(error: jai_link::LinkError) -> Self {
        Self::Link(NativeFailure::new(error))
    }
    pub(super) fn link_message(operation: &'static str, message: impl Into<String>) -> Self {
        Self::link(jai_link::LinkError::Driver {
            operation,
            message: message.into(),
        })
    }

    pub fn diagnostic(
        &self,
        file: Option<jai_base::FileId>,
        range: jai_base::TextRange,
    ) -> jai_base::Diagnostic {
        if let Some(failure) = self.layout_failure() {
            return failure
                .diagnostic(file.map(|file| jai_base::SourceAnchor { file, span: range }));
        }
        let mut diagnostic = match file {
            Some(file) => jai_base::Diagnostic::in_file(
                file,
                jai_base::Severity::Error,
                range,
                self.primary_message(),
            ),
            None => {
                jai_base::Diagnostic::new(jai_base::Severity::Error, range, self.primary_message())
            },
        };
        diagnostic.identity = Some(self.diagnostic_identity());
        diagnostic.arguments = self.diagnostic_arguments();
        if let Self::Codegen(failure) = self
            && !matches!(
                failure.error.cause(),
                jai_codegen_llvm::CodegenError::Layout(_)
                    | jai_codegen_llvm::CodegenError::SourceOperation { .. }
                    | jai_codegen_llvm::CodegenError::StaticSymbolicStorage { .. }
                    | jai_codegen_llvm::CodegenError::SnapshotTarget { .. }
                    | jai_codegen_llvm::CodegenError::CompilerStack { .. }
                    | jai_codegen_llvm::CodegenError::LlvmUnavailable { .. }
                    | jai_codegen_llvm::CodegenError::UnsupportedOption { .. }
                    | jai_codegen_llvm::CodegenError::Io { .. }
            )
        {
            // Native lowering consumes an admitted executable. Missing records,
            // unsupported IR and verifier/API refusals are compiler failures;
            // library, file and declared representation failures remain distinct.
            return jai_base::SemanticCause::internal(diagnostic)
                .diagnostic()
                .clone();
        }
        diagnostic
    }

    fn diagnostic_identity(&self) -> jai_base::DiagnosticIdentity {
        match self {
            Self::Codegen(failure) => {
                jai_base::DiagnosticIdentity::from_kind(codegen_identity(&failure.error))
            },
            Self::Link(failure) => failure.error.identity(),
            Self::UnsupportedOperation { operation, .. } => {
                jai_base::DiagnosticIdentity::from_kind(operation.identity_kind())
            },
            Self::Io { .. } => native_fallback_identity(),
        }
    }

    fn diagnostic_arguments(&self) -> Vec<jai_base::DiagnosticArgument> {
        let mut arguments = match self {
            Self::Codegen(failure) => codegen_arguments(&failure.error),
            Self::Link(failure) => failure.error.arguments(),
            Self::UnsupportedOperation { operation, .. } => {
                vec![jai_base::DiagnosticArgument::operation(operation.message())]
            },
            Self::Io { .. } => Vec::new(),
        };
        arguments.extend(
            self.context_frames()
                .iter()
                .flat_map(NativeContextFrame::arguments),
        );
        arguments
    }

    fn primary_message(&self) -> String {
        match self {
            Self::Codegen(failure) => format_codegen_error(&failure.error),
            Self::Link(failure) => failure.error.message(),
            Self::UnsupportedOperation { operation, .. } => operation.message().into(),
            Self::Io { path, message } => format!("{}: {message}", path.display()),
        }
    }

    fn layout_failure(&self) -> Option<&jai_semantic_model::LayoutFailure> {
        match self {
            Self::Codegen(failure) => codegen_layout_failure(&failure.error),
            _ => None,
        }
    }

    /// Flatten the public diagnostic text with its ordered native context.
    pub fn rendered_message(&self) -> String {
        let diagnostic = self.diagnostic(None, jai_base::TextRange::new(0, 0));
        self.context_frames().iter().fold(
            diagnostic.public_message().into_owned(),
            |message, context| format!("{}: {message}", context.message()),
        )
    }

    /// Project the failure without looking up source files in a frontend workspace.
    pub fn source_free_diagnostic_report(&self) -> DriverDiagnostic {
        let source_span = match self {
            Self::Codegen(failure) => failure.error.source_span(),
            _ => None,
        };
        let contexts = self.context_frames();
        let mut library_locations = contexts.iter().filter_map(NativeContextFrame::source_site);
        let library_location = library_locations
            .next()
            .filter(|_| library_locations.next().is_none());
        let location = source_span
            .map(|span| (span.file, span.range))
            .or(library_location);
        let file = location.map(|(file, _)| file);
        let range = location.map_or(jai_base::TextRange::new(0, 0), |(_, range)| range);
        let primary = jai_base::DiagnosticReportRecord {
            diagnostic: self.diagnostic(file, range),
            source: None,
        };
        let related = contexts
            .iter()
            .filter(|frame| location.is_none() || frame.source_site() != location)
            .enumerate()
            .map(|(index, frame)| {
                let (file, range) = frame
                    .source_site()
                    .map_or((None, jai_base::TextRange::new(0, 0)), |(file, range)| {
                        (Some(file), range)
                    });
                let diagnostic = match file {
                    Some(file) => jai_base::Diagnostic::in_file(
                        file,
                        jai_base::Severity::Note,
                        range,
                        frame.message(),
                    ),
                    None => {
                        jai_base::Diagnostic::new(jai_base::Severity::Note, range, frame.message())
                    },
                };
                jai_base::DiagnosticReportRecord {
                    diagnostic: diagnostic
                        .with_identity(jai_base::DiagnosticIdentity::native_context(index as u32)),
                    source: None,
                }
            });
        let causes = self.typed_cause_diagnostics();
        let report = jai_base::DiagnosticReport::new(
            jai_base::DiagnosticSourceArena::default(),
            jai_base::DiagnosticGroupOrder {
                source_order: jai_base::DiagnosticSourceOrder::Unpositioned,
                unit: None,
                sequence: 0,
            },
            jai_base::DiagnosticCascadeGroup::new(primary)
                .with_related(related)
                .with_causes(causes),
        );
        DriverDiagnostic {
            workspace_by_group: vec![None; report.groups().len()],
            report: Box::new(report),
        }
    }

    fn context_frames(&self) -> &[NativeContextFrame] {
        match self {
            Self::Codegen(failure) => &failure.context,
            Self::Link(failure) => &failure.context,
            Self::UnsupportedOperation { context, .. } => context,
            Self::Io { .. } => &[],
        }
    }

    fn typed_cause_diagnostics(&self) -> Vec<jai_base::DiagnosticReportRecord> {
        if let Self::Link(failure) = self {
            let mut causes = Vec::new();
            let mut note = |message: String| {
                let diagnostic = jai_base::Diagnostic::new(
                    jai_base::Severity::Note,
                    jai_base::TextRange::new(0, 0),
                    message,
                )
                .with_identity(jai_base::DiagnosticIdentity::native_context(
                    causes.len() as u32
                ));
                causes.push(jai_base::DiagnosticReportRecord {
                    diagnostic,
                    source: None,
                });
            };
            if let Some(output) = failure
                .error
                .stderr()
                .map(str::trim_end)
                .filter(|s| !s.is_empty())
            {
                note(output.to_owned());
            }
            if let Some(message) = failure.error.finished_observer_failure() {
                note(format!("write linker report: {message}"));
            }
            if let Some(report) = failure.error.cleanup() {
                for message in report.diagnostic_messages() {
                    note(message);
                }
            }
            let help = failure.error.missing_tool_help().or_else(|| match failure.error.primary() {
                jai_link::LinkError::MissingArchive {layout: Some(jai_base::DistributionLayout::Installed), ..} => Some("restore `lib/` from the same distribution as `bin/jai`"),
                jai_link::LinkError::HostCompilerFailed { .. } => Some("set `CC` to a working C compiler or unset it to use `cc`"),
                _ => failure.error.linker_causes().find_map(|cause| {
                    if matches!(cause, jai_link::LinkerCause::MissingLibrary(_)) {
                        Some("supply the library's development files for the target or use `#library` with a local path")
                    } else if matches!(cause, jai_link::LinkerCause::UndefinedSymbol(_)) && failure.context.iter().any(|frame| matches!(frame, NativeContextFrame::ForeignSymbol { .. })) {
                        Some("check the foreign name and whether the linked library exports it")
                    } else { None }
                }),
            }.map(str::to_owned));
            if let Some(help) = help {
                note(help);
                causes.last_mut().unwrap().diagnostic.is_help = true;
            }
            return causes;
        }
        let errors = match self {
            Self::Codegen(failure) => match &*failure.error {
                jai_codegen_llvm::CodegenError::TypedConstantEnvironmentVerification(errors)
                | jai_codegen_llvm::CodegenError::TypedConstantVerification { errors, .. }
                | jai_codegen_llvm::CodegenError::JirVerification { errors, .. } => errors,
                _ => return Vec::new(),
            },
            _ => return Vec::new(),
        };
        errors
            .iter()
            .map(|error| {
                let diagnostic = jai_base::Diagnostic::new(
                    jai_base::Severity::Note,
                    jai_base::TextRange::new(0, 0),
                    error.to_string(),
                )
                .with_identity(error.identity())
                .with_arguments(error.arguments());
                let diagnostic = jai_base::SemanticCause::internal(diagnostic)
                    .diagnostic()
                    .clone();
                jai_base::DiagnosticReportRecord {
                    diagnostic,
                    source: None,
                }
            })
            .collect()
    }
}

fn native_fallback_identity() -> jai_base::DiagnosticIdentity {
    jai_base::DiagnosticIdentity::from_kind(
        jai_base::DiagnosticIdentityKind::JaiDriverNativeFallback,
    )
}

fn codegen_layout_failure(
    error: &jai_codegen_llvm::CodegenError,
) -> Option<&jai_semantic_model::LayoutFailure> {
    match error {
        jai_codegen_llvm::CodegenError::AtSource { error, .. } => codegen_layout_failure(error),
        jai_codegen_llvm::CodegenError::Layout(failure) => Some(failure),
        _ => None,
    }
}

fn codegen_identity(error: &jai_codegen_llvm::CodegenError) -> jai_base::DiagnosticIdentityKind {
    match error {
        jai_codegen_llvm::CodegenError::StaticSymbolicStorage { .. } => {
            jai_base::DiagnosticIdentityKind::JaiCodegenLlvmUnsupportedType
        },
        jai_codegen_llvm::CodegenError::AtSource { error, .. } => codegen_identity(error),
        jai_codegen_llvm::CodegenError::SnapshotTarget { .. } => {
            jai_base::DiagnosticIdentityKind::JaiCodegenLlvmInvalidFunction
        },
        jai_codegen_llvm::CodegenError::Layout(failure) => failure.cause.identity_kind(),
        jai_codegen_llvm::CodegenError::TypedConstantEnvironmentVerification(_) => {
            jai_base::DiagnosticIdentityKind::JaiCodegenLlvmTypedConstantEnvironmentVerification
        },
        jai_codegen_llvm::CodegenError::TypedConstantVerification { .. } => {
            jai_base::DiagnosticIdentityKind::JaiCodegenLlvmTypedConstantVerification
        },
        jai_codegen_llvm::CodegenError::JirVerification { .. } => {
            jai_base::DiagnosticIdentityKind::JaiCodegenLlvmJirVerification
        },
        jai_codegen_llvm::CodegenError::MissingType(_) => {
            jai_base::DiagnosticIdentityKind::JaiCodegenLlvmMissingType
        },
        jai_codegen_llvm::CodegenError::MissingValue(_) => {
            jai_base::DiagnosticIdentityKind::JaiCodegenLlvmMissingValue
        },
        jai_codegen_llvm::CodegenError::MissingPlace(_) => {
            jai_base::DiagnosticIdentityKind::JaiCodegenLlvmMissingPlace
        },
        jai_codegen_llvm::CodegenError::MissingConstant(_) => {
            jai_base::DiagnosticIdentityKind::JaiCodegenLlvmMissingConstant
        },
        jai_codegen_llvm::CodegenError::UnsupportedType { .. } => {
            jai_base::DiagnosticIdentityKind::JaiCodegenLlvmUnsupportedType
        },
        jai_codegen_llvm::CodegenError::UnsupportedInstruction(_) => {
            jai_base::DiagnosticIdentityKind::JaiCodegenLlvmUnsupportedInstruction
        },
        jai_codegen_llvm::CodegenError::SourceOperation { .. } => {
            jai_base::DiagnosticIdentityKind::JaiCodegenLlvmUnsupportedInstruction
        },
        jai_codegen_llvm::CodegenError::UnsupportedTerminator(_) => {
            jai_base::DiagnosticIdentityKind::JaiCodegenLlvmUnsupportedTerminator
        },
        jai_codegen_llvm::CodegenError::InvalidFunction(_) => {
            jai_base::DiagnosticIdentityKind::JaiCodegenLlvmInvalidFunction
        },
        jai_codegen_llvm::CodegenError::CompilerStack { .. }
        | jai_codegen_llvm::CodegenError::LlvmUnavailable { .. }
        | jai_codegen_llvm::CodegenError::UnsupportedOption { .. }
        | jai_codegen_llvm::CodegenError::Llvm { .. } => {
            jai_base::DiagnosticIdentityKind::JaiCodegenLlvmLlvm
        },
        jai_codegen_llvm::CodegenError::Io { .. } => {
            jai_base::DiagnosticIdentityKind::JaiCodegenLlvmIo
        },
    }
}

fn codegen_arguments(error: &jai_codegen_llvm::CodegenError) -> Vec<jai_base::DiagnosticArgument> {
    match error {
        jai_codegen_llvm::CodegenError::StaticSymbolicStorage { target } => {
            vec![jai_base::DiagnosticArgument::name(target.clone())]
        },
        jai_codegen_llvm::CodegenError::AtSource { error, .. } => codegen_arguments(error),
        jai_codegen_llvm::CodegenError::SnapshotTarget { target, allocation } => vec![
            jai_base::DiagnosticArgument::name(target.to_string()),
            jai_base::DiagnosticArgument::name(allocation.clone()),
        ],
        jai_codegen_llvm::CodegenError::Layout(failure) => failure.cause.arguments(),
        jai_codegen_llvm::CodegenError::TypedConstantEnvironmentVerification(errors) => errors
            .iter()
            .flat_map(jai_jir::VerifyError::arguments)
            .collect(),
        jai_codegen_llvm::CodegenError::TypedConstantVerification { function, errors }
        | jai_codegen_llvm::CodegenError::JirVerification { function, errors } => {
            let mut arguments = vec![jai_base::DiagnosticArgument::name(function.clone())];
            arguments.extend(errors.iter().flat_map(jai_jir::VerifyError::arguments));
            arguments
        },
        _ => Vec::new(),
    }
}

fn format_codegen_error(error: &jai_codegen_llvm::CodegenError) -> String {
    match error {
        jai_codegen_llvm::CodegenError::SourceOperation { message } => {
            format!("{}: {message}", jai_base::compiler_build_description())
        },
        jai_codegen_llvm::CodegenError::StaticSymbolicStorage { target } => format!(
            "{}: target '{target}' cannot emit partially overwritten symbolic storage in static data.",
            jai_base::compiler_build_description()
        ),
        jai_codegen_llvm::CodegenError::AtSource { error, .. } => format_codegen_error(error),
        jai_codegen_llvm::CodegenError::SnapshotTarget { target, allocation } => format!(
            "{}: target '{target}' has no snapshot allocator fault owner for default-issued allocation '{allocation}'.",
            jai_base::compiler_build_description()
        ),
        jai_codegen_llvm::CodegenError::Layout(failure) => {
            jai_semantic_model::render_layout_failure(&failure.cause)
        },
        jai_codegen_llvm::CodegenError::TypedConstantEnvironmentVerification(errors) => format!(
            "typed constant environment verification failed: {}",
            errors
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("; ")
        ),
        jai_codegen_llvm::CodegenError::TypedConstantVerification { function, errors } => format!(
            "typed constant verification failed for {function}: {}",
            errors
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("; ")
        ),
        jai_codegen_llvm::CodegenError::JirVerification { function, errors } => format!(
            "JIR verification failed for {function}: {}",
            errors
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join("; ")
        ),
        jai_codegen_llvm::CodegenError::MissingType(type_id) => {
            format!("LLVM code generation is missing type {}", type_id.0)
        },
        jai_codegen_llvm::CodegenError::MissingValue(value) => {
            format!("LLVM code generation is missing value {}", value.0)
        },
        jai_codegen_llvm::CodegenError::MissingPlace(place) => {
            format!("LLVM code generation is missing place {}", place.0)
        },
        jai_codegen_llvm::CodegenError::MissingConstant(constant) => {
            format!("LLVM code generation is missing constant {constant}")
        },
        jai_codegen_llvm::CodegenError::UnsupportedType { ty, message } => format!(
            "LLVM code generation does not support type {}: {message}",
            ty.0
        ),
        jai_codegen_llvm::CodegenError::UnsupportedInstruction(message) => {
            format!("LLVM code generation does not support an instruction: {message}")
        },
        jai_codegen_llvm::CodegenError::UnsupportedTerminator(message) => {
            format!("LLVM code generation does not support a terminator: {message}")
        },
        jai_codegen_llvm::CodegenError::InvalidFunction(message) => {
            format!("LLVM function is invalid: {message}")
        },
        jai_codegen_llvm::CodegenError::Llvm { message } => {
            format!("in-process LLVM failed: {message}")
        },
        jai_codegen_llvm::CodegenError::CompilerStack { message }
        | jai_codegen_llvm::CodegenError::UnsupportedOption { message } => message.clone(),
        jai_codegen_llvm::CodegenError::LlvmUnavailable { message } => {
            format!("cannot load the LLVM library: {message}")
        },
        jai_codegen_llvm::CodegenError::Io { path, message } => {
            format!("cannot write LLVM artifact {}: {message}", path.display())
        },
    }
}

impl std::fmt::Display for NativeBuildError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.rendered_message())
    }
}

impl From<NativeBuildError> for DriverError {
    fn from(error: NativeBuildError) -> Self {
        Self::NativeBuild(error)
    }
}

#[cfg(test)]
mod tests {
    use jai_base::{FileId, SourceAnchor, TextRange};
    use jai_semantic_model::{LinkerLibraryIdentity, ResolvedLibraryRequest};

    use super::*;

    #[test]
    fn undefined_symbol_prefers_its_own_declaration() {
        let file = FileId(7);
        let range = TextRange::new(101, 109);
        let mut requirement = LibraryRequirement {
            identity: ResolvedLibraryRequest::External(LinkerLibraryIdentity::LogicalName(
                "sample".into(),
            )),
            spec: None,
            file: FileId(1),
            span: TextRange::new(10, 20),
            declaration: None,
            symbols: Default::default(),
        };
        requirement.require_symbol("with_site", Some(SourceAnchor { file, span: range }));
        requirement.require_symbol("no_site", None);
        let frame = |cause| NativeContextFrame::for_linker_cause(&requirement, cause);
        assert_eq!(
            frame(jai_link::LinkerCause::UndefinedSymbol("with_site")),
            Some(NativeContextFrame::ForeignSymbol {
                symbol: "with_site".into(),
                file,
                range
            })
        );
        for cause in [
            jai_link::LinkerCause::UndefinedSymbol("no_site"),
            jai_link::LinkerCause::MissingLibrary("sample"),
        ] {
            assert_eq!(
                frame(cause),
                Some(NativeContextFrame::library(&requirement))
            );
        }
        assert_eq!(
            frame(jai_link::LinkerCause::UndefinedSymbol("unrelated")),
            None
        );
    }
}
