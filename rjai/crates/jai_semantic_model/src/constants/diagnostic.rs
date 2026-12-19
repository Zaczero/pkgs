use jai_base::{
    Diagnostic, DiagnosticArgument, DiagnosticCode, DiagnosticIdentity, DiagnosticLocation,
    DiagnosticSourceSpan, Severity, SourceAnchor, TextRange,
};

/// A constant-evaluator diagnostic whose range is relative to its input and
/// has no source owner until the caller relates it to the originating HIR.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct UnplacedDiagnostic {
    code: Option<DiagnosticCode>,
    identity: Option<DiagnosticIdentity>,
    severity: Severity,
    range: TextRange,
    arguments: Vec<DiagnosticArgument>,
    message: String,
    notes: Vec<Diagnostic>,
}

impl UnplacedDiagnostic {
    pub fn new(
        code: Option<DiagnosticCode>,
        severity: Severity,
        range: TextRange,
        message: impl Into<String>,
    ) -> Self {
        Self {
            code,
            identity: None,
            severity,
            range,
            arguments: Vec::new(),
            message: message.into(),
            notes: Vec::new(),
        }
    }

    pub fn with_identity(mut self, identity: DiagnosticIdentity) -> Self {
        self.identity = Some(identity);
        self
    }

    pub fn with_arguments(
        mut self,
        arguments: impl IntoIterator<Item = DiagnosticArgument>,
    ) -> Self {
        self.arguments = arguments.into_iter().collect();
        self
    }

    pub fn is_error(&self) -> bool {
        self.severity == Severity::Error
    }

    pub fn code(&self) -> Option<DiagnosticCode> {
        self.code
    }

    pub fn arguments(&self) -> &[DiagnosticArgument] {
        &self.arguments
    }

    pub fn identity(&self) -> Option<DiagnosticIdentity> {
        self.identity
    }

    pub fn message(&self) -> &str {
        &self.message
    }

    pub fn relative_range(&self) -> TextRange {
        self.range
    }

    pub fn severity(&self) -> Severity {
        self.severity
    }

    pub fn notes(&self) -> &[Diagnostic] {
        &self.notes
    }

    pub(crate) fn from_relative_diagnostic(diagnostic: Diagnostic) -> Self {
        let fields = diagnostic.into_fields();
        assert!(
            matches!(&fields.location, jai_base::DiagnosticLocation::Unlocated(_)),
            "only unlocated diagnostics can become input-relative diagnostics"
        );
        Self {
            code: fields.code,
            identity: fields.identity,
            severity: fields.severity,
            range: fields.location.range(),
            arguments: fields.arguments,
            message: fields.message,
            notes: fields.notes,
        }
    }

    /// Place a diagnostic whose range is not relative to the source anchor.
    pub fn placed_at(self, anchor: SourceAnchor) -> Diagnostic {
        self.into_diagnostic(Some(anchor.file), anchor.span)
    }

    /// Translate a diagnostic range relative to the source anchor's span.
    pub fn placed_within(self, anchor: SourceAnchor) -> Diagnostic {
        let anchor_len = anchor.span.end.saturating_sub(anchor.span.start);
        let relative_start = self.range.start.min(anchor_len);
        let relative_end = self.range.end.max(self.range.start).min(anchor_len);
        let range = TextRange {
            start: anchor.span.start.saturating_add(relative_start),
            end: anchor.span.start.saturating_add(relative_end),
        };
        self.into_diagnostic(Some(anchor.file), range)
    }

    /// Place an expression-relative diagnostic without discarding its source owner.
    ///
    /// A zero-relative range denotes the whole expression; other ranges are
    /// translated and bounded within it.
    pub fn placed_in_location(
        self,
        location: &DiagnosticLocation,
    ) -> Result<Diagnostic, jai_base::DiagnosticSourceSpanError> {
        let relative = self.range;
        match location {
            DiagnosticLocation::Unlocated(span) => Ok(source_buffer_diagnostic(self, *span)),
            DiagnosticLocation::Source(anchor) => Ok(if relative == TextRange::new(0, 0) {
                self.placed_at(*anchor)
            } else {
                self.placed_within(*anchor)
            }),
            DiagnosticLocation::Retained(source) => {
                let expression = source.range();
                let range = if relative == TextRange::new(0, 0) {
                    expression
                } else {
                    let length = expression.end.saturating_sub(expression.start);
                    let start = relative.start.min(length);
                    let end = relative.end.max(relative.start).min(length);
                    TextRange {
                        start: expression.start.saturating_add(start),
                        end: expression.start.saturating_add(end),
                    }
                };
                let retained =
                    DiagnosticSourceSpan::new(std::sync::Arc::clone(source.source()), range)?;
                Ok(self
                    .into_diagnostic(None, range)
                    .with_retained_source(retained))
            },
        }
    }

    fn into_diagnostic(self, file: Option<jai_base::FileId>, range: TextRange) -> Diagnostic {
        let mut diagnostic = match file {
            Some(file) => Diagnostic::in_file(file, self.severity, range, self.message),
            None => Diagnostic::new(self.severity, range, self.message),
        };
        diagnostic.code = self.code;
        diagnostic.identity = self.identity;
        diagnostic.arguments = self.arguments;
        diagnostic.notes = self.notes;
        diagnostic
    }
}

/// Keep the source-buffer-only type-input APIs useful when their caller has
/// not assigned a `FileId`. File-backed semantic analysis uses `SourceAnchor`.
pub(crate) fn source_buffer_diagnostic(
    diagnostic: UnplacedDiagnostic,
    span: TextRange,
) -> Diagnostic {
    let relative = diagnostic.relative_range();
    if relative == TextRange::new(0, 0) {
        diagnostic.into_diagnostic(None, span)
    } else {
        let span_len = span.end.saturating_sub(span.start);
        let relative_start = relative.start.min(span_len);
        let relative_end = relative.end.max(relative.start).min(span_len);
        diagnostic.into_diagnostic(None, TextRange {
            start: span.start.saturating_add(relative_start),
            end: span.start.saturating_add(relative_end),
        })
    }
}
