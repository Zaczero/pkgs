use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::{
    CompileTimeTermination, DiagnosticOccurrence, DiagnosticSourceArena, DiagnosticSourceOrigin,
    DiagnosticSourceRef, DiagnosticSourceSpan, FileId, FxBuildHasher, HashMap, HashSet,
    ObservationId, SourceKind, SourceOrigin, SourceRevision, TextRange, UnitId,
};

mod identity;
mod render;
#[cfg(test)]
mod tests;

pub use identity::{
    ALL_DIAGNOSTIC_IDENTITY_KINDS, ALL_DIAGNOSTIC_NAMESPACES, DiagnosticIdentityKind,
    DiagnosticNamespace,
};
pub use render::{
    DiagnosticRenderer, DiagnosticStyle, DiagnosticView, DiagnosticWorkspace, RenderOptions,
    render_highlighted_line,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Severity {
    Error,
    Warning,
    Info,
    Note,
}

/// Stable machine-facing diagnostic category. The string is part of the compiler contract and
/// must not be changed merely to improve prose; change the message instead.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DiagnosticCode(pub &'static str);

impl DiagnosticCode {
    pub const SYNTAX_UNEXPECTED_DELIMITER: Self = Self("RJAI1001");
    pub const SYNTAX_MISSING_DELIMITER: Self = Self("RJAI1002");
    pub const SYNTAX_INVALID_UTF8: Self = Self("RJAI1003");
    pub const SYNTAX_INVALID_STRING: Self = Self("RJAI1004");
    pub const SYNTAX_INVALID_DIRECTIVE: Self = Self("RJAI1005");
    pub const SYNTAX_DEPTH_LIMIT: Self = Self("RJAI1006");
    pub const MACRO_EXPANSION_DEPTH: Self = Self("RJAI1007");
    pub const MACRO_EXPANSION_CYCLE: Self = Self("RJAI1008");
    pub const SYNTAX_MALFORMED_EXPRESSION: Self = Self("RJAI1009");
    pub const MODULE_INVALID_PATH: Self = Self("RJAI3001");
    pub const MODULE_UNRESOLVED_PATH: Self = Self("RJAI3002");
    pub const MODULE_TARGET_UNKNOWN: Self = Self("RJAI3003");
    /// A compile-time execution failure. The code names the display family;
    /// the producer identity carries the precise variant.
    pub const CTFE_FAILURE: Self = Self("RJAI4001");

    // Keep the public optional lookup separate from `FromStr`: diagnostics
    // parsing treats unknown codes as ordinary absence, not a parse error.
    #[expect(
        clippy::should_implement_trait,
        reason = "unknown diagnostic codes are ordinary absence rather than a FromStr error"
    )]
    pub fn from_str(value: &str) -> Option<Self> {
        Some(match value {
            "RJAI1001" => Self::SYNTAX_UNEXPECTED_DELIMITER,
            "RJAI1002" => Self::SYNTAX_MISSING_DELIMITER,
            "RJAI1003" => Self::SYNTAX_INVALID_UTF8,
            "RJAI1004" => Self::SYNTAX_INVALID_STRING,
            "RJAI1005" => Self::SYNTAX_INVALID_DIRECTIVE,
            "RJAI1006" => Self::SYNTAX_DEPTH_LIMIT,
            "RJAI1007" => Self::MACRO_EXPANSION_DEPTH,
            "RJAI1008" => Self::MACRO_EXPANSION_CYCLE,
            "RJAI1009" => Self::SYNTAX_MALFORMED_EXPRESSION,
            "RJAI3001" => Self::MODULE_INVALID_PATH,
            "RJAI3002" => Self::MODULE_UNRESOLVED_PATH,
            "RJAI3003" => Self::MODULE_TARGET_UNKNOWN,
            "RJAI4001" => Self::CTFE_FAILURE,
            _ => return None,
        })
    }
}

/// Typed kind of the failure represented by a diagnostic. This is intentionally
/// separate from `DiagnosticCode`, which is a compatibility category. A
/// retained failure occurrence identifies one instance of this kind.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
pub struct DiagnosticIdentity {
    pub namespace: DiagnosticNamespace,
    pub kind: u32,
}

impl DiagnosticIdentity {
    pub const fn from_kind(kind: DiagnosticIdentityKind) -> Self {
        Self {
            namespace: kind.namespace(),
            kind: kind.code(),
        }
    }

    pub const fn kind_variant(self) -> Option<DiagnosticIdentityKind> {
        DiagnosticIdentityKind::from_identity(self)
    }

    /// Identity ranges assigned by a producer index remain explicit until
    /// their owner replaces that index with a named diagnostic field.
    #[doc(hidden)]
    const fn indexed(namespace: DiagnosticNamespace, kind: u32) -> Self {
        Self { namespace, kind }
    }

    /// Cause identities from compile-time task reports retain their historical
    /// sequential range until task 402 moves the cause index into a field.
    #[doc(hidden)]
    pub const fn coordinator_cause(index: u32) -> Self {
        Self::indexed(DiagnosticNamespace::JaiCtfeCoordinator, 2 + index)
    }

    /// Native context frames retain their report-local index until task 402
    /// moves it into a field.
    #[doc(hidden)]
    pub const fn native_context(index: u32) -> Self {
        Self::indexed(DiagnosticNamespace::JaiDriverNativeContext, index)
    }
}

/// Closed, inert values which a producer may attach to a diagnostic. Values
/// are data only; rendering never interprets them as executable formatting.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum DiagnosticArgument {
    Name(String),
    Count(u64),
    Type(String),
    Path(String),
    Operation(String),
    /// Opaque producer text which is useful to inspect but is not interpreted
    /// by the renderer. Linker stderr is the current consumer.
    Text(String),
}

impl DiagnosticArgument {
    pub fn name(value: impl Into<String>) -> Self {
        Self::Name(value.into())
    }
    pub fn count(value: u64) -> Self {
        Self::Count(value)
    }
    pub fn type_display(value: impl Into<String>) -> Self {
        Self::Type(value.into())
    }
    pub fn path(value: impl Into<String>) -> Self {
        Self::Path(value.into())
    }
    pub fn operation(value: impl Into<String>) -> Self {
        Self::Operation(value.into())
    }
    pub fn text(value: impl Into<String>) -> Self {
        Self::Text(value.into())
    }
}

/// The source owner and range of the expression that caused a diagnostic.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct SourceAnchor {
    pub file: FileId,
    pub span: TextRange,
}

/// One diagnostic location authority.
///
/// Source-backed producer diagnostics carry a FileId and range until report
/// capture. A retained source span keeps its exact bytes and owner until that
/// capture binds it to the report's source arena.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum DiagnosticLocation {
    Unlocated(TextRange),
    Source(SourceAnchor),
    Retained(DiagnosticSourceSpan),
}

impl DiagnosticLocation {
    pub fn file(&self) -> Option<FileId> {
        match self {
            Self::Unlocated(_) => None,
            Self::Source(anchor) => Some(anchor.file),
            Self::Retained(source) => Some(source.anchor().file),
        }
    }

    pub fn range(&self) -> TextRange {
        match self {
            Self::Unlocated(range) => *range,
            Self::Source(anchor) => anchor.span,
            Self::Retained(source) => source.range(),
        }
    }

    pub fn retained_source(&self) -> Option<&DiagnosticSourceSpan> {
        match self {
            Self::Retained(source) => Some(source),
            Self::Unlocated(_) | Self::Source(_) => None,
        }
    }
}

/// A diagnostic, one pointer wide: fallible compiler operations return
/// `Result<T, Diagnostic>` on paths that almost always succeed, and a boxed
/// payload keeps that result the size of `T`.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Diagnostic(Box<DiagnosticFields>);

#[doc(hidden)]
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum DiagnosticControl {
    CompileTimeExit(std::sync::Arc<CompileTimeTermination>),
    CompilerReport(ObservationId),
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub struct DiagnosticFields {
    pub location: DiagnosticLocation,
    /// Assigned public category, or `None` when this failure has no diagnostic code.
    pub code: Option<DiagnosticCode>,
    /// The producer's typed cause, when it can distinguish this failure from
    /// another diagnostic without relying on its rendered wording.
    pub identity: Option<DiagnosticIdentity>,
    pub severity: Severity,
    pub arguments: Vec<DiagnosticArgument>,
    pub message: String,
    /// Short explanation attached to this record’s source range.
    pub label: Option<String>,
    /// Distinguish actionable help from other supporting notes.
    pub is_help: bool,
    /// A real point at byte zero, rather than a file-only source anchor.
    pub point_at_start: bool,
    /// Process-local compiler control metadata, never part of diagnostic text
    /// or machine-readable output.
    pub(crate) control: Option<DiagnosticControl>,
    /// Process-local cause identity, retained only for publication and folding.
    pub(crate) failure_occurrence: Option<DiagnosticOccurrence>,
    // Out-of-band developer evidence, independent of public message redaction.
    developer_detail: Option<Arc<str>>,
    /// Places that explain this diagnostic, reported with it: where
    /// compile-time code stopped, for one.
    pub notes: Vec<Diagnostic>,
}

impl std::ops::Deref for Diagnostic {
    type Target = DiagnosticFields;

    fn deref(&self) -> &DiagnosticFields {
        &self.0
    }
}

impl std::ops::DerefMut for Diagnostic {
    fn deref_mut(&mut self) -> &mut DiagnosticFields {
        &mut self.0
    }
}

impl std::fmt::Debug for Diagnostic {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}

impl std::fmt::Debug for DiagnosticFields {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DiagnosticFields")
            .field("file", &self.location.file())
            .field("code", &self.code)
            .field("identity", &self.identity)
            .field("severity", &self.severity)
            .field("range", &self.location.range())
            .field("arguments", &self.arguments)
            .field("message", &self.message)
            .field("label", &self.label)
            .field("is_help", &self.is_help)
            .field("control", &self.control)
            .field("notes", &self.notes)
            .finish()
    }
}

impl Diagnostic {
    #[doc(hidden)]
    pub fn with_developer_detail(mut self, detail: Arc<str>) -> Self {
        self.developer_detail = Some(detail);
        self
    }

    #[doc(hidden)]
    pub fn developer_detail(&self) -> Option<&str> {
        self.developer_detail.as_deref()
    }

    pub fn into_fields(self) -> DiagnosticFields {
        *self.0
    }

    pub fn file(&self) -> Option<FileId> {
        self.location.file()
    }

    pub fn range(&self) -> TextRange {
        self.location.range()
    }

    /// Whether source-facing reports must hide the retained cause text.
    #[doc(hidden)]
    pub fn is_internal(&self) -> bool {
        self.failure_occurrence.as_ref().map_or_else(
            || {
                self.identity
                    == Some(DiagnosticIdentity::from_kind(
                        crate::DiagnosticIdentityKind::JaiSemaJirInternal,
                    ))
            },
            DiagnosticOccurrence::is_internal,
        )
    }

    /// Source-facing text for human and machine reports. Internal cause details
    /// remain in `message` for compiler inspection, without exposing their IDs
    /// or implementation representations as a source-program diagnosis.
    pub fn public_message(&self) -> std::borrow::Cow<'_, str> {
        if self.is_internal() {
            format!(
                "Internal compiler error in {}.",
                crate::compiler_build_description()
            )
            .into()
        } else {
            self.message.as_str().into()
        }
    }

    pub fn location(&self) -> &DiagnosticLocation {
        &self.location
    }

    pub fn set_location(&mut self, location: DiagnosticLocation) {
        self.location = location;
    }

    pub fn set_source_anchor(&mut self, anchor: SourceAnchor) {
        self.set_location(DiagnosticLocation::Source(anchor));
    }

    pub fn set_range(&mut self, range: TextRange) -> Result<(), crate::DiagnosticSourceSpanError> {
        let location = match &self.location {
            DiagnosticLocation::Unlocated(_) => DiagnosticLocation::Unlocated(range),
            DiagnosticLocation::Source(anchor) => DiagnosticLocation::Source(SourceAnchor {
                file: anchor.file,
                span: range,
            }),
            DiagnosticLocation::Retained(source) => DiagnosticLocation::Retained(
                DiagnosticSourceSpan::new(Arc::clone(source.source()), range)?,
            ),
        };
        self.location = location;
        Ok(())
    }

    pub fn with_location(mut self, location: DiagnosticLocation) -> Self {
        self.set_location(location);
        self
    }

    pub fn with_source_anchor(self, anchor: SourceAnchor) -> Self {
        self.with_location(DiagnosticLocation::Source(anchor))
    }

    pub fn with_retained_source(self, source: DiagnosticSourceSpan) -> Self {
        self.with_location(DiagnosticLocation::Retained(source))
    }

    pub fn new(severity: Severity, range: TextRange, message: impl Into<String>) -> Self {
        Self(Box::new(DiagnosticFields {
            location: DiagnosticLocation::Unlocated(range),
            code: None,
            identity: None,
            severity,
            arguments: Vec::new(),
            message: message.into(),
            label: None,
            is_help: false,
            point_at_start: false,
            control: None,
            failure_occurrence: None,
            developer_detail: None,
            notes: Vec::new(),
        }))
    }

    pub fn in_file(
        file: FileId,
        severity: Severity,
        range: TextRange,
        message: impl Into<String>,
    ) -> Self {
        Self::new(severity, range, message).with_source_anchor(SourceAnchor { file, span: range })
    }

    pub fn coded(
        code: DiagnosticCode,
        severity: Severity,
        range: TextRange,
        message: impl Into<String>,
    ) -> Self {
        let mut diagnostic = Self::new(severity, range, message);
        diagnostic.code = Some(code);
        diagnostic
    }

    pub fn coded_in_file(
        file: FileId,
        code: DiagnosticCode,
        severity: Severity,
        range: TextRange,
        message: impl Into<String>,
    ) -> Self {
        Self::coded(code, severity, range, message)
            .with_source_anchor(SourceAnchor { file, span: range })
    }

    pub fn with_identity(mut self, identity: DiagnosticIdentity) -> Self {
        self.identity = Some(identity);
        self
    }

    /// The opaque process-local identity of a retained semantic failure.
    ///
    /// This is compiler transport metadata, not a stable diagnostic ID.
    #[doc(hidden)]
    pub fn failure_occurrence(&self) -> Option<DiagnosticOccurrence> {
        self.failure_occurrence.clone()
    }

    pub(crate) fn with_failure_occurrence(mut self, occurrence: DiagnosticOccurrence) -> Self {
        assert!(
            self.failure_occurrence.is_none(),
            "a diagnostic occurrence cannot be replaced"
        );
        self.failure_occurrence = Some(occurrence);
        self
    }

    /// Merge another projection of this retained failure into its source
    /// diagnostic. A changed location is kept as a related projection rather
    /// than replacing the original error.
    #[doc(hidden)]
    pub fn merge_failure_occurrence_projection(&mut self, mut projection: Diagnostic) {
        let occurrence = self
            .failure_occurrence()
            .expect("the retained diagnostic has a cause occurrence");
        assert_eq!(
            projection.failure_occurrence().as_ref(),
            Some(&occurrence),
            "only projections of the same retained cause can be merged"
        );

        if !same_diagnostic_presentation(self, &projection) {
            let mut context = projection.clone();
            context.notes.clear();
            if !self.notes.contains(&context) {
                self.notes.push(context);
            }
        }
        for note in std::mem::take(&mut projection.notes) {
            if !self.notes.contains(&note) {
                self.notes.push(note);
            }
        }
    }

    #[doc(hidden)]
    pub fn with_control(mut self, control: DiagnosticControl) -> Self {
        self.control = Some(control);
        self
    }

    #[doc(hidden)]
    pub fn take_control(&mut self) -> Option<DiagnosticControl> {
        self.control.take()
    }

    pub fn with_arguments(
        mut self,
        arguments: impl IntoIterator<Item = DiagnosticArgument>,
    ) -> Self {
        self.arguments = arguments.into_iter().collect();
        self
    }

    pub fn is_error_in_file(&self, file: FileId) -> bool {
        self.severity == Severity::Error && self.file() == Some(file)
    }

    pub fn is_error_within(&self, anchor: SourceAnchor) -> bool {
        self.is_error_in_file(anchor.file)
            && anchor.span.start <= self.range().start
            && self.range().end <= anchor.span.end
    }
}

/// Append a diagnostic event, merging only projections of an existing issued failure.
#[doc(hidden)]
pub fn append_diagnostic_occurrence(diagnostics: &mut Vec<Diagnostic>, incoming: Diagnostic) {
    if let Some(occurrence) = incoming.failure_occurrence()
        && let Some(existing) = diagnostics
            .iter_mut()
            .find(|existing| existing.failure_occurrence().as_ref() == Some(&occurrence))
    {
        existing.merge_failure_occurrence_projection(incoming);
    } else {
        diagnostics.push(incoming);
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct DiagnosticReportRecord {
    pub diagnostic: Diagnostic,
    pub source: Option<DiagnosticSourceRef>,
}

impl DiagnosticReportRecord {
    /// Move a retained source binding into this report's immutable source arena.
    ///
    /// The record's diagnostic is left with its ordinary location anchor; the
    /// exact source bytes and owner now live in the arena entry referenced by
    /// `source`.
    pub fn bind_retained_source(&mut self, sources: &mut DiagnosticSourceArena) -> bool {
        let Some(retained) = self.diagnostic.location.retained_source() else {
            return false;
        };
        let source = Arc::clone(retained.source());
        let anchor = retained.anchor();
        let reference = sources.capture_source_origin_snapshot(&source);
        self.diagnostic
            .set_location(DiagnosticLocation::Source(anchor));
        self.source = Some(reference);
        true
    }
}

/// One producer-authored failure and the records which explain its consequences.
/// Unstamped records in different groups remain independent. Groups carrying
/// the same retained failure occurrence share one primary. A source-distinct
/// projection of that primary is retained as related context.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiagnosticCascadeGroup {
    pub primary: DiagnosticReportRecord,
    pub related: Vec<DiagnosticReportRecord>,
    pub causes: Vec<DiagnosticReportRecord>,
}

impl DiagnosticCascadeGroup {
    /// A group for `primary`, whose notes are the places reported with it.
    pub fn new(mut primary: DiagnosticReportRecord) -> Self {
        let related = std::mem::take(&mut primary.diagnostic.notes)
            .into_iter()
            .map(|diagnostic| DiagnosticReportRecord {
                diagnostic,
                source: None,
            })
            .collect();
        Self {
            primary,
            related,
            causes: Vec::new(),
        }
    }

    pub fn with_related(
        mut self,
        related: impl IntoIterator<Item = DiagnosticReportRecord>,
    ) -> Self {
        self.related.extend(related);
        self
    }

    pub fn with_causes(mut self, causes: impl IntoIterator<Item = DiagnosticReportRecord>) -> Self {
        self.causes.extend(causes);
        self
    }

    pub fn deduplicate(&mut self) {
        deduplicate_records(&mut self.related, DiagnosticRecordRole::Related, None);
        deduplicate_records(&mut self.causes, DiagnosticRecordRole::Cause, None);
    }

    pub fn deduplicate_with_sources(&mut self, sources: &DiagnosticSourceArena) {
        deduplicate_records(
            &mut self.related,
            DiagnosticRecordRole::Related,
            Some(sources),
        );
        deduplicate_records(&mut self.causes, DiagnosticRecordRole::Cause, Some(sources));
    }

    pub fn records(&self) -> impl Iterator<Item = &DiagnosticReportRecord> {
        std::iter::once(&self.primary)
            .chain(self.related.iter())
            .chain(self.causes.iter())
    }

    pub fn records_mut(&mut self) -> impl Iterator<Item = &mut DiagnosticReportRecord> {
        std::iter::once(&mut self.primary)
            .chain(self.related.iter_mut())
            .chain(self.causes.iter_mut())
    }
}

/// Where a group's failure sits in prepared-source order, which is neither
/// FileId nor path order. A group whose record names no prepared source is
/// unpositioned, and every positioned group precedes every unpositioned one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum DiagnosticSourceOrder {
    Position(u32),
    Unpositioned,
}

impl DiagnosticSourceOrder {
    /// The order of a source found at `index` in the prepared sources, or of
    /// one that was not found.
    pub fn at(index: Option<usize>) -> Self {
        index.map_or(Self::Unpositioned, |index| Self::Position(index as u32))
    }
}

/// Ordering assigned by the producer while its source and unit order are
/// still available. `sequence` is monotonic within the producer ingress.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct DiagnosticGroupOrder {
    pub source_order: DiagnosticSourceOrder,
    pub unit: Option<UnitId>,
    pub sequence: u64,
}

/// Immutable source-backed diagnostic groups crossing a compiler boundary.
/// A report always holds at least one group, whose primary is the report's
/// primary; "nothing to report" is the absence of a report. Groups stay in
/// producer order, and the private order sidecar prevents that order from
/// being reconstructed from rendered fields after capture.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DiagnosticReport {
    pub sources: DiagnosticSourceArena,
    groups: Vec<DiagnosticCascadeGroup>,
    orders: Vec<DiagnosticGroupOrder>,
}

impl DiagnosticReport {
    /// A report of one group.
    pub fn new(
        mut sources: DiagnosticSourceArena,
        order: DiagnosticGroupOrder,
        mut group: DiagnosticCascadeGroup,
    ) -> Self {
        lift_primary_notes(&mut group);
        bind_retained_group_sources(&mut sources, &mut group);
        group.deduplicate_with_sources(&sources);
        Self {
            sources,
            groups: vec![group],
            orders: vec![order],
        }
    }

    /// The report of `groups` in producer order, or `None` when there are no
    /// groups to report.
    pub fn from_ordered_groups(
        sources: DiagnosticSourceArena,
        groups: impl IntoIterator<Item = (DiagnosticGroupOrder, DiagnosticCascadeGroup)>,
    ) -> Option<Self> {
        Self::from_ordered_groups_with_metadata(
            sources,
            groups.into_iter().map(|(order, group)| (order, group, ())),
        )
        .map(|(report, _)| report)
    }

    /// The report of `groups` and their metadata in producer order, or `None`
    /// when there are no groups.
    ///
    /// Metadata follows its group through the canonical ordering and duplicate
    /// primary merge. If two groups share one retained cause occurrence, the
    /// first group in report order remains canonical and supplies the returned
    /// metadata; later groups contribute supporting records only.
    pub fn from_ordered_groups_with_metadata<M>(
        mut sources: DiagnosticSourceArena,
        groups: impl IntoIterator<Item = (DiagnosticGroupOrder, DiagnosticCascadeGroup, M)>,
    ) -> Option<(Self, Vec<M>)> {
        let mut groups = groups.into_iter().collect::<Vec<_>>();
        if groups.is_empty() {
            return None;
        }
        for (_, group, _) in &mut groups {
            lift_primary_notes(group);
        }
        for (_, group, _) in &mut groups {
            bind_retained_group_sources(&mut sources, group);
        }
        for (_, group, _) in &mut groups {
            group.deduplicate_with_sources(&sources);
        }
        groups.sort_by_key(|(order, ..)| *order);
        groups = merge_duplicate_primary_occurrences(groups, &sources);
        let mut orders = Vec::with_capacity(groups.len());
        let mut groups_by_order = Vec::with_capacity(groups.len());
        let mut metadata = Vec::with_capacity(groups.len());
        for (order, group, item_metadata) in groups {
            orders.push(order);
            groups_by_order.push(group);
            metadata.push(item_metadata);
        }
        Some((
            Self {
                sources,
                groups: groups_by_order,
                orders,
            },
            metadata,
        ))
    }

    pub fn groups(&self) -> &[DiagnosticCascadeGroup] {
        &self.groups
    }

    pub fn orders(&self) -> &[DiagnosticGroupOrder] {
        &self.orders
    }

    pub fn groups_mut(&mut self) -> &mut [DiagnosticCascadeGroup] {
        &mut self.groups
    }

    pub fn primary(&self) -> &DiagnosticReportRecord {
        &self.groups[0].primary
    }

    pub fn records(&self) -> Vec<&DiagnosticReportRecord> {
        self.groups
            .iter()
            .flat_map(DiagnosticCascadeGroup::records)
            .collect()
    }

    pub fn flattened(&self) -> Vec<DiagnosticReportRecord> {
        self.records().into_iter().cloned().collect()
    }

    pub fn error_count(&self) -> usize {
        let mut occurrences = HashSet::with_capacity_and_hasher(self.groups.len(), FxBuildHasher);
        self.records()
            .into_iter()
            .filter(|record| {
                if record.diagnostic.severity != Severity::Error {
                    return false;
                }
                record
                    .diagnostic
                    .failure_occurrence()
                    .is_none_or(|occurrence| occurrences.insert(occurrence))
            })
            .count()
    }

    /// Assign a distinct producer sequence to each group in the report. This
    /// is used when independently produced reports are joined after their
    /// original ingress; source and unit ordering remain unchanged.
    pub fn assign_sequences(&mut self, next: &mut u64) {
        for order in &mut self.orders {
            order.sequence = *next;
            *next = (*next).saturating_add(1);
        }
    }

    /// Merge another report while remapping its source references by complete
    /// immutable snapshots and resolved ancestry. Group and record order stay producer-authored.
    pub fn append(&mut self, other: DiagnosticReport) {
        let source_map = self.sources.merge(&other.sources);
        let mut ordered = self
            .orders
            .drain(..)
            .zip(self.groups.drain(..))
            .map(|(order, group)| (order, group, ()))
            .collect::<Vec<_>>();
        for (order, mut group) in other.orders.into_iter().zip(other.groups) {
            remap_group_sources(&mut group, &source_map);
            ordered.push((order, group, ()));
        }
        ordered.sort_by_key(|(order, ..)| *order);
        ordered = merge_duplicate_primary_occurrences(ordered, &self.sources);
        let mut orders = Vec::with_capacity(ordered.len());
        let mut groups = Vec::with_capacity(ordered.len());
        for (order, group, ()) in ordered {
            orders.push(order);
            groups.push(group);
        }
        (self.orders, self.groups) = (orders, groups);
    }

    /// Merge another report's immutable source snapshots and attach its
    /// primary as a cause. Supporting records keep their related/cause roles
    /// and producer order, even when that cause is also a primary in this report.
    pub fn attach_causes(&mut self, other: DiagnosticReport) {
        let source_map = self.sources.merge(&other.sources);
        for group in &mut self.groups {
            lift_primary_notes(group);
        }
        let mut related = Vec::new();
        let mut causes = Vec::new();
        for mut group in other.groups {
            remap_group_sources(&mut group, &source_map);
            lift_primary_notes(&mut group);
            causes.push(group.primary);
            related.extend(group.related);
            causes.extend(group.causes);
        }
        self.groups[0].related.extend(related);
        self.groups[0].causes.extend(causes);
        self.groups[0].deduplicate_with_sources(&self.sources);
    }
}

fn bind_retained_group_sources(
    sources: &mut DiagnosticSourceArena,
    group: &mut DiagnosticCascadeGroup,
) {
    for record in group.records_mut() {
        record.bind_retained_source(sources);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum DiagnosticRecordRole {
    Related,
    Cause,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum DiagnosticSourceKey {
    Unbound,
    Missing(DiagnosticSourceRef),
    Retained(DiagnosticSourceSpan),
    Snapshot {
        reference: DiagnosticSourceRef,
        file: FileId,
        revision: SourceRevision,
        kind: SourceKind,
        source_origin: Option<SourceOrigin>,
        origin: Option<DiagnosticSourceOrigin>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct DiagnosticDedupKey {
    identity: DiagnosticIdentity,
    // Arguments are typed, owned, and already in producer-defined positional
    // order.
    arguments: Vec<DiagnosticArgument>,
    file: Option<FileId>,
    source: DiagnosticSourceKey,
    range: TextRange,
    severity: Severity,
    role: DiagnosticRecordRole,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct DiagnosticPresentationKey {
    file: Option<FileId>,
    code: Option<DiagnosticCode>,
    identity: Option<DiagnosticIdentity>,
    severity: Severity,
    range: TextRange,
    arguments: Vec<DiagnosticArgument>,
    message: String,
    control: Option<DiagnosticControl>,
}

fn same_diagnostic_presentation(left: &Diagnostic, right: &Diagnostic) -> bool {
    left.location() == right.location()
        && left.code == right.code
        && left.identity == right.identity
        && left.severity == right.severity
        && left.arguments == right.arguments
        && left.message == right.message
        && left.control == right.control
}

fn same_record_presentation(
    left: &DiagnosticReportRecord,
    right: &DiagnosticReportRecord,
    sources: Option<&DiagnosticSourceArena>,
) -> bool {
    same_diagnostic_presentation(&left.diagnostic, &right.diagnostic)
        && diagnostic_source_key(left, sources) == diagnostic_source_key(right, sources)
        && left.diagnostic.notes == right.diagnostic.notes
}

fn lift_primary_notes(group: &mut DiagnosticCascadeGroup) {
    let notes = std::mem::take(&mut group.primary.diagnostic.notes)
        .into_iter()
        .map(|diagnostic| DiagnosticReportRecord {
            diagnostic,
            source: None,
        })
        .collect::<Vec<_>>();
    group.related.splice(0..0, notes);
}

fn merge_duplicate_primary_occurrences<M>(
    groups: Vec<(DiagnosticGroupOrder, DiagnosticCascadeGroup, M)>,
    sources: &DiagnosticSourceArena,
) -> Vec<(DiagnosticGroupOrder, DiagnosticCascadeGroup, M)> {
    let mut unique = Vec::with_capacity(groups.len());
    let mut primary_by_occurrence = HashMap::with_capacity_and_hasher(groups.len(), FxBuildHasher);

    for (order, mut group, metadata) in groups {
        let Some(occurrence) = group.primary.diagnostic.failure_occurrence() else {
            unique.push((order, group, metadata));
            continue;
        };
        let Some(index) = primary_by_occurrence.get(&occurrence).copied() else {
            primary_by_occurrence.insert(occurrence, unique.len());
            unique.push((order, group, metadata));
            continue;
        };

        let existing = &mut unique[index].1;
        if !same_record_presentation(&existing.primary, &group.primary, Some(sources)) {
            existing.related.push(group.primary);
        } else {
            existing
                .related
                .extend(group.primary.diagnostic.notes.drain(..).map(|diagnostic| {
                    DiagnosticReportRecord {
                        diagnostic,
                        source: None,
                    }
                }));
        }
        existing.related.extend(group.related);
        existing.causes.extend(group.causes);
    }

    for (_, group, _) in &mut unique {
        group.deduplicate_with_sources(sources);
    }
    unique
}

fn diagnostic_source_key(
    record: &DiagnosticReportRecord,
    sources: Option<&DiagnosticSourceArena>,
) -> DiagnosticSourceKey {
    let Some(reference) = record.source else {
        return record
            .diagnostic
            .location()
            .retained_source()
            .cloned()
            .map_or(DiagnosticSourceKey::Unbound, DiagnosticSourceKey::Retained);
    };
    let Some(source) = sources.and_then(|sources| sources.get(reference)) else {
        return DiagnosticSourceKey::Missing(reference);
    };
    DiagnosticSourceKey::Snapshot {
        reference,
        file: source.file,
        revision: source.revision,
        kind: source.kind.clone(),
        source_origin: source.source_origin.clone(),
        origin: source.origin.clone(),
    }
}

fn deduplicate_records(
    records: &mut Vec<DiagnosticReportRecord>,
    role: DiagnosticRecordRole,
    sources: Option<&DiagnosticSourceArena>,
) {
    let mut unique: Vec<DiagnosticReportRecord> = Vec::with_capacity(records.len());
    let mut seen = HashSet::with_capacity_and_hasher(records.len(), FxBuildHasher);
    let mut occurrences = HashMap::<
        (
            DiagnosticOccurrence,
            DiagnosticRecordRole,
            DiagnosticPresentationKey,
            DiagnosticSourceKey,
        ),
        Vec<usize>,
    >::with_capacity_and_hasher(records.len(), FxBuildHasher);
    for record in records.drain(..) {
        let diagnostic = &record.diagnostic;
        if let Some(occurrence) = diagnostic.failure_occurrence() {
            let key = (
                occurrence,
                role,
                DiagnosticPresentationKey {
                    file: diagnostic.file(),
                    code: diagnostic.code,
                    identity: diagnostic.identity,
                    severity: diagnostic.severity,
                    range: diagnostic.range(),
                    arguments: diagnostic.arguments.clone(),
                    message: diagnostic.message.clone(),
                    control: diagnostic.control.clone(),
                },
                diagnostic_source_key(&record, sources),
            );
            let prior = occurrences.entry(key).or_default();
            if prior
                .iter()
                .any(|index| unique[*index].diagnostic.notes == diagnostic.notes)
            {
                continue;
            }
            prior.push(unique.len());
            unique.push(record);
            continue;
        }
        let Some(identity) = diagnostic.identity else {
            unique.push(record);
            continue;
        };
        let key = DiagnosticDedupKey {
            identity,
            arguments: diagnostic.arguments.clone(),
            file: diagnostic.file(),
            source: diagnostic_source_key(&record, sources),
            range: diagnostic.range(),
            severity: diagnostic.severity,
            role,
        };
        if seen.insert(key) {
            unique.push(record);
        }
    }
    *records = unique;
}

fn remap_group_sources(group: &mut DiagnosticCascadeGroup, source_map: &[DiagnosticSourceRef]) {
    for record in group.records_mut() {
        if let Some(source) = record.source {
            record.source = source_map.get(source.0 as usize).copied();
        }
    }
}
