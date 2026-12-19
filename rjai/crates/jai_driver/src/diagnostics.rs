use std::sync::Arc;

use serde::Serialize;

use super::*;

mod developer;

pub use developer::write_developer_ice_report;

/// A validated canonical report. Source snapshots and producer-owned
/// diagnostic identity live in `report`.
#[derive(Clone, PartialEq, Eq)]
pub struct DriverDiagnostic {
    pub report: Box<jai_base::DiagnosticReport>,
    /// Workspace presentation context for each report group.
    pub workspace_by_group: Vec<Option<jai_base::DiagnosticWorkspace>>,
}

impl std::fmt::Debug for DriverDiagnostic {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DriverDiagnostic")
            .field("group_count", &self.report.groups().len())
            .field("error_count", &self.report.error_count())
            .field("workspace_context_count", &self.workspace_by_group.len())
            .finish()
    }
}

impl std::fmt::Display for DriverDiagnostic {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (index, record) in self.diagnostics().into_iter().enumerate() {
            if index != 0 {
                formatter.write_str("\n")?;
            }
            formatter.write_str(&record.diagnostic.public_message())?;
        }
        Ok(())
    }
}

/// A native failure together with diagnostics added during cleanup.
pub struct ReportedDriverError {
    cause: Box<DriverError>,
    report: DriverDiagnostic,
}

impl std::fmt::Debug for ReportedDriverError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ReportedDriverError")
            .field("report", &self.report)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Display for ReportedDriverError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.report, formatter)
    }
}

impl std::error::Error for ReportedDriverError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.cause.as_ref())
    }
}

impl ReportedDriverError {
    pub fn typed_cause(&self) -> &DriverError {
        &self.cause
    }
}

fn compiler_stack_report(error: &jai_base::CompilerStackSpawnError) -> DriverDiagnostic {
    DriverDiagnostic::source_free(jai_base::UnitId(0), error.to_string(), 0)
}

impl DriverError {
    /// Return the complete report for source binding and CLI rendering.
    pub fn into_diagnostic_report(self) -> DriverDiagnostic {
        match self {
            Self::CompilerStack(error) => compiler_stack_report(&error),
            Self::Diagnostic(report) => report,
            Self::Reported(reported) => reported.report,
            Self::NativeBuild(error) => error.source_free_diagnostic_report(),
        }
    }
}

impl DriverDiagnostic {
    pub fn primary(&self) -> &jai_base::DiagnosticReportRecord {
        self.report.primary()
    }

    /// Return the complete bounded diagnostic report in display order. Source
    /// references are already bound, so no transport hint participates in rendering.
    pub fn diagnostics(&self) -> Vec<&jai_base::DiagnosticReportRecord> {
        self.report.records()
    }

    pub fn sources(&self) -> &jai_base::DiagnosticSourceArena {
        &self.report.sources
    }

    pub fn source_free(unit: jai_base::UnitId, message: impl Into<String>, sequence: u64) -> Self {
        Self::source_free_with_severity(unit, jai_base::Severity::Error, message, sequence)
    }

    /// Attach a driver diagnostic to the source image retained by its producer.
    pub fn source_snapshot(
        snapshot: Arc<jai_base::SourceOriginSnapshot>,
        message: impl Into<String>,
    ) -> Self {
        let span = jai_base::DiagnosticSourceSpan::new(
            Arc::clone(&snapshot),
            jai_base::TextRange::new(0, 0),
        )
        .expect("the beginning of a retained source is a valid range");
        let diagnostic =
            jai_base::Diagnostic::new(jai_base::Severity::Error, span.range(), message)
                .with_retained_source(span);
        retained_diagnostic_report(diagnostic)
    }

    pub fn source_free_with_severity(
        unit: jai_base::UnitId,
        severity: jai_base::Severity,
        message: impl Into<String>,
        sequence: u64,
    ) -> Self {
        let message = message.into();
        report_only(
            jai_base::Diagnostic::new(severity, jai_base::TextRange::new(0, 0), message),
            unit,
            sequence,
        )
    }
}

pub(crate) fn merge_driver_diagnostics(
    diagnostics: impl IntoIterator<Item = DriverDiagnostic>,
) -> Option<DriverDiagnostic> {
    let mut sources = jai_base::DiagnosticSourceArena::default();
    let mut ordered = Vec::new();
    for diagnostic in diagnostics {
        let source_map = sources.merge(&diagnostic.report.sources);
        for (index, (order, mut group)) in diagnostic
            .report
            .orders()
            .iter()
            .copied()
            .zip(diagnostic.report.groups().iter().cloned())
            .enumerate()
        {
            for record in group.records_mut() {
                if let Some(source) = record.source {
                    record.source = source_map.get(source.0 as usize).copied();
                }
            }
            ordered.push((
                order,
                group,
                diagnostic
                    .workspace_by_group
                    .get(index)
                    .cloned()
                    .unwrap_or(None),
            ));
        }
    }
    let (report, workspace_by_group) =
        jai_base::DiagnosticReport::from_ordered_groups_with_metadata(sources, ordered)?;
    Some(DriverDiagnostic {
        report: Box::new(report),
        workspace_by_group,
    })
}

fn retained_diagnostic_report(diagnostic: jai_base::Diagnostic) -> DriverDiagnostic {
    let mut sources = jai_base::DiagnosticSourceArena::default();
    let mut primary = jai_base::DiagnosticReportRecord {
        diagnostic,
        source: None,
    };
    primary.bind_retained_source(&mut sources);
    let report = jai_base::DiagnosticReport::new(
        sources,
        jai_base::DiagnosticGroupOrder {
            source_order: jai_base::DiagnosticSourceOrder::Unpositioned,
            unit: None,
            sequence: 0,
        },
        jai_base::DiagnosticCascadeGroup::new(primary),
    );
    DriverDiagnostic {
        workspace_by_group: vec![None; report.groups().len()],
        report: Box::new(report),
    }
}

fn report_only(
    diagnostic: jai_base::Diagnostic,
    unit: jai_base::UnitId,
    sequence: u64,
) -> DriverDiagnostic {
    let report = jai_base::DiagnosticReport::new(
        jai_base::DiagnosticSourceArena::default(),
        jai_base::DiagnosticGroupOrder {
            source_order: jai_base::DiagnosticSourceOrder::Unpositioned,
            unit: Some(unit),
            sequence,
        },
        jai_base::DiagnosticCascadeGroup::new(jai_base::DiagnosticReportRecord {
            diagnostic,
            source: None,
        }),
    );
    DriverDiagnostic {
        workspace_by_group: vec![None; 1],
        report: Box::new(report),
    }
}

/// Attach cleanup evidence without losing the underlying native error.
pub(crate) fn source_free_driver_error_with_diagnostics(
    error: DriverError,
    additional: impl IntoIterator<Item = DriverDiagnostic>,
) -> DriverError {
    let (cause, primary) = match error {
        DriverError::CompilerStack(ref spawn) => {
            let report = compiler_stack_report(spawn);
            (Some(Box::new(error)), report)
        },
        DriverError::Diagnostic(report) => (None, report),
        DriverError::Reported(reported) => (Some(reported.cause), reported.report),
        DriverError::NativeBuild(ref native) => {
            let report = native.source_free_diagnostic_report();
            (Some(Box::new(error)), report)
        },
    };
    let report = merge_driver_diagnostics(std::iter::once(primary).chain(additional))
        .expect("the primary report contains a diagnostic group");
    match cause {
        Some(cause) => DriverError::Reported(ReportedDriverError { cause, report }),
        None => DriverError::Diagnostic(report),
    }
}

/// Render one canonical report in established display order, one block per
/// cascade group. The report owns both records and immutable source snapshots;
/// no driver hint or typed transport projection participates here.
pub fn render_diagnostic_report(
    report: &jai_base::DiagnosticReport,
    options: jai_base::RenderOptions,
    workspace_by_group: &[Option<jai_base::DiagnosticWorkspace>],
) -> Vec<String> {
    let renderer = jai_base::DiagnosticRenderer::with_options(&report.sources, options);
    renderer.render_groups(report.groups().iter().enumerate().map(|(index, group)| {
        (
            workspace_by_group.get(index).and_then(Option::as_ref),
            group,
        )
    }))
}

#[derive(Serialize)]
struct MachineRange {
    start: u32,
    end: u32,
}

#[derive(Serialize)]
struct MachineSourceOrigin<'a> {
    #[serde(flatten)]
    parent: MachineSourceOriginParent,
    call_site: MachineRange,
    definition_site: Option<MachineRange>,
    label: &'a str,
}

#[derive(Serialize)]
#[serde(untagged)]
/// Canonical owners retain their fingerprint array. Pre-instance sources carry
/// an explicit template object, preserving their distinct graph-issued owner.
enum MachineSourceOwner {
    Instance([u8; 32]),
    Template {
        template: jai_base::TemplateSourceOwner,
    },
}

impl From<jai_base::SourceOwnerIdentity<jai_base::UnitInstanceFingerprint>> for MachineSourceOwner {
    fn from(owner: jai_base::SourceOwnerIdentity<jai_base::UnitInstanceFingerprint>) -> Self {
        match owner {
            jai_base::SourceOwnerIdentity::Instance(instance) => Self::Instance(instance.0),
            jai_base::SourceOwnerIdentity::Template(template) => Self::Template { template },
        }
    }
}

#[derive(Serialize)]
#[serde(tag = "parent_kind", rename_all = "snake_case")]
enum MachineSourceOriginParent {
    Local {
        parent_file: u32,
    },
    External {
        parent_file: u32,
        parent_owner: MachineSourceOwner,
        parent_revision: u64,
    },
}

#[derive(Serialize)]
struct MachineResolvedOrigin<'a> {
    parent_ref: u32,
    call_site: MachineRange,
    definition_site: Option<MachineRange>,
    label: &'a str,
}

#[derive(Serialize)]
struct MachineSource<'a> {
    reference: u32,
    file: u32,
    revision: u64,
    path: String,
    kind: &'static str,
    bytes: &'a [u8],
    semantic_owner: Option<MachineSourceOwner>,
    source_origin: Option<MachineSourceOrigin<'a>>,
    origin: Option<MachineResolvedOrigin<'a>>,
}

#[derive(Serialize)]
struct MachineSourceRecord<'a> {
    report: usize,
    format: &'static str,
    version: u32,
    record_type: &'static str,
    #[serde(flatten)]
    source: MachineSource<'a>,
}

#[derive(Serialize)]
struct MachineDiagnostic<'a> {
    report: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    workspace: Option<&'a jai_base::DiagnosticWorkspace>,
    format: &'static str,
    version: u32,
    record_type: &'static str,
    group: usize,
    record: usize,
    role: &'static str,
    code: Option<&'a str>,
    severity: &'static str,
    message: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    label: Option<&'a str>,
    file: Option<u32>,
    range: MachineRange,
    source_ref: Option<u32>,
}

fn machine_range(range: jai_base::TextRange) -> MachineRange {
    MachineRange {
        start: range.start,
        end: range.end,
    }
}

fn machine_source<'a>(source: &'a jai_base::DiagnosticSource) -> MachineSource<'a> {
    MachineSource {
        reference: source.source.0,
        file: source.file.0,
        revision: source.revision.0,
        path: jai_base::path_display_for_machine(&source.path),
        kind: match &source.kind {
            jai_base::SourceKind::Physical => "physical",
            jai_base::SourceKind::Generated => "generated",
        },
        bytes: source.bytes.as_ref(),
        semantic_owner: source.semantic_owner.map(Into::into),
        source_origin: source
            .source_origin
            .as_ref()
            .map(|origin| MachineSourceOrigin {
                parent: match &origin.parent {
                    jai_base::SourceOriginParent::Local(file) => MachineSourceOriginParent::Local {
                        parent_file: file.0,
                    },
                    jai_base::SourceOriginParent::External(snapshot) => {
                        MachineSourceOriginParent::External {
                            parent_file: snapshot.source.id.0,
                            parent_owner: snapshot.owner.into(),
                            parent_revision: snapshot.source.revision.0,
                        }
                    },
                },
                call_site: machine_range(origin.call_site),
                definition_site: origin.definition_site.map(machine_range),
                label: &origin.label,
            }),
        origin: source.origin.as_ref().map(|origin| MachineResolvedOrigin {
            parent_ref: origin.parent.0,
            call_site: machine_range(origin.call_site),
            definition_site: origin.definition_site.map(machine_range),
            label: &origin.label,
        }),
    }
}

fn machine_severity(severity: jai_base::Severity) -> &'static str {
    match severity {
        jai_base::Severity::Error => "error",
        jai_base::Severity::Warning => "warning",
        jai_base::Severity::Info => "info",
        jai_base::Severity::Note => "note",
    }
}

/// Report-local order and roles for the structured public and private records.
fn structured_records(
    group: &jai_base::DiagnosticCascadeGroup,
) -> impl Iterator<Item = (&'static str, &jai_base::DiagnosticReportRecord)> {
    std::iter::once(("primary", &group.primary))
        .chain(group.related.iter().map(|record| ("related", record)))
        .chain(group.causes.iter().map(|record| ("cause", record)))
}

/// Encode the existing stable JSONL mode from the same canonical report used
/// by the human renderer. The record schema remains version 1 and intentionally
/// keeps diagnostics on the caller-selected data stream.
pub fn render_diagnostic_report_jsonl_v1(
    report: &jai_base::DiagnosticReport,
) -> Result<Vec<String>, String> {
    let mut bytes = Vec::new();
    write_diagnostic_report_jsonl_v1(report, &mut bytes).map_err(|error| error.to_string())?;
    Ok(String::from_utf8(bytes)
        .expect("JSON is UTF-8")
        .lines()
        .map(str::to_owned)
        .collect())
}

/// Stream v1 records, preserving arena IDs and all available generation ancestors.
/// Source records precede diagnostics; their IDs need not be consecutive.
pub fn write_diagnostic_report_jsonl_v1(
    report: &jai_base::DiagnosticReport,
    out: impl std::io::Write,
) -> std::io::Result<()> {
    write_numbered_report_jsonl_v1(report.view(), 0, &[], out)
}

/// Stream one report in a multi-report invocation. Source, group and record
/// numbers are local to `number`, including references to generation parents.
pub fn write_numbered_report_jsonl_v1(
    report: jai_base::DiagnosticView<'_>,
    number: usize,
    workspaces: &[Option<jai_base::DiagnosticWorkspace>],
    mut out: impl std::io::Write,
) -> std::io::Result<()> {
    let mut used = std::collections::BTreeSet::new();
    for (_, record) in report.groups.iter().flat_map(structured_records) {
        let mut next = record.source;
        while let Some(id) = next {
            if !used.insert(id) {
                break;
            }
            next = report
                .source(id)
                .and_then(|s| s.origin.as_ref())
                .map(|origin| origin.parent);
        }
    }
    for id in used {
        let source = report
            .source(id)
            .ok_or_else(|| std::io::Error::other("diagnostic references missing source"))?;
        serde_json::to_writer(&mut out, &MachineSourceRecord {
            report: number,
            format: "jai-diagnostics-jsonl",
            version: 1,
            record_type: "source",
            source: machine_source(source),
        })?;
        out.write_all(b"\n")?;
    }
    for (group_index, group) in report.groups.iter().enumerate() {
        for (record_index, (role, record)) in structured_records(group).enumerate() {
            let message = record.diagnostic.public_message();
            let diagnostic = MachineDiagnostic {
                report: number,
                workspace: workspaces.get(group_index).and_then(Option::as_ref),
                format: "jai-diagnostics-jsonl",
                version: 1,
                record_type: "diagnostic",
                group: group_index,
                record: record_index,
                role,
                code: record.diagnostic.code.map(|code| code.0),
                severity: if record.diagnostic.is_help {
                    "help"
                } else {
                    machine_severity(record.diagnostic.severity)
                },
                message: &message,
                label: record.diagnostic.label.as_deref(),
                file: record.diagnostic.file().map(|file| file.0),
                range: machine_range(record.diagnostic.range()),
                source_ref: record.source.map(|source| source.0),
            };
            serde_json::to_writer(&mut out, &diagnostic)?;
            out.write_all(b"\n")?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
