//! Writes selected fields of retained internal diagnostics and opt-in developer evidence.

use std::io;
use std::path::Path;

use jai_base::DiagnosticReport;

/// Write the canonical report's internal diagnostic records to a fresh Unix
/// file (0600) as private JSON lines. `None` disables reporting; a report with
/// neither internal records nor private evidence never touches the path. The caller must choose a trusted
/// parent directory. On write failure the file may contain a partial report;
/// an existing path (including a symlink) is never opened for writing.
#[doc(hidden)]
pub fn write_developer_ice_report(
    report: &DiagnosticReport,
    path: Option<&Path>,
) -> io::Result<()> {
    let Some(path) = path else { return Ok(()) };
    let records = report
        .groups()
        .iter()
        .enumerate()
        .flat_map(|(group_index, group)| {
            super::structured_records(group)
                .enumerate()
                .filter(|(_, (_, record))| {
                    record.diagnostic.is_internal()
                        || record.diagnostic.developer_detail().is_some()
                })
                .map(move |(index, (role, record))| (group_index, index, role, record))
        });
    let mut records = records.peekable();
    if records.peek().is_none() {
        return Ok(());
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Err(io::ErrorKind::Unsupported.into())
    }
    #[cfg(unix)]
    {
        use std::fs::{OpenOptions, Permissions};
        use std::io::Write;
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

        // Exclusive creation rejects all existing final components, without a
        // check-then-open window. The mode is restrictive before any write.
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)?;
        file.set_permissions(Permissions::from_mode(0o600))?;
        for (group, index, role, record) in records {
            let diagnostic = &record.diagnostic;
            let source = record
                .source
                .and_then(|reference| report.sources.get(reference));
            let mut row = serde_json::json!({
                "group": group,
                "record": index,
                "role": role,
                "identity": diagnostic.identity,
                "kind": diagnostic.identity.and_then(|identity| identity.kind_variant())
                    .map(|kind| format!("{kind:?}")),
                "arguments": diagnostic.arguments,
                "message": diagnostic.message,
                "file": diagnostic.file().map(|file| file.0),
                "range": super::machine_range(diagnostic.range()),
                "source_ref": record.source.map(|reference| reference.0),
                "source_path": source.map(|source| jai_base::path_display_for_machine(&source.path)),
                "source_revision": source.map(|source| source.revision.0),
            });
            if let Some(detail) = diagnostic.developer_detail() {
                row["developer_detail"] = serde_json::Value::String(detail.to_owned());
            }
            serde_json::to_writer(&mut file, &row)?;
            file.write_all(b"\n")?;
        }
        Ok(())
    }
}
