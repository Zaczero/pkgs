//! Publish file companions before the image commit point under the caller's
//! namespace lock. Readers do not observe a single multi-file rename.

use std::fs;

use jai_link::CleanupOperation;
use jai_session::InvocationSources;

use super::super::publication_fs::record;
use super::*;

pub(super) fn io_error(path: &Path, error: impl std::fmt::Display) -> NativeBuildError {
    NativeBuildError::Io {
        path: path.to_owned(),
        message: error.to_string(),
    }
}

/// Borrowed paths must not become outputs, e.g. an application consuming
/// an import library with the same basename as its own exported API.
pub(in super::super) fn link_inputs(prepared: &jai_link::PreparedLink<'_>) -> InvocationSources {
    let plan = prepared.plan();
    InvocationSources::new(
        plan.objects
            .iter()
            .chain(plan.startup.iter().flat_map(|s| &s.objects))
            .chain(&prepared.runtime_inputs().archives)
            .cloned()
            .chain(
                plan.archive_inputs
                    .iter()
                    .map(|input| input.path().to_owned()),
            ),
    )
}

pub(super) fn commit(
    control: &NativeBuildControl<'_>,
    inputs: &InvocationSources,
    staged: &Path,
    output: &Path,
    generated: &mut GeneratedNativeFiles,
    companions: &[(PathBuf, &Path)],
) -> Result<(), DriverError> {
    require_staged_output(staged)?;
    for (path, _) in companions {
        require_staged_output(path)?;
    }
    let ticket = admit_native_publication(control)?;
    generated.validate_debug_documents()?;
    let mut previous = Vec::new();
    for path in std::iter::once(output).chain(companions.iter().map(|(_, path)| *path)) {
        check_destination(control.protected_sources.as_ref(), path)?;
        check_destination(Some(inputs), path)?;
        if !previous.is_empty()
            && InvocationSources::new(previous.iter().cloned())
                .protects(path)
                .map_err(|e| io_error(path, e))?
        {
            return Err(io_error(path, "image and companion destinations alias each other").into());
        }
        previous.push(path.to_owned());
    }
    publish(companions, ticket, staged, output, generated)?;
    generated.publish_debug_documents();
    Ok(())
}

// A bounded set of companions. Pin each previous generation in the private
// directory before replacing it; never move the old image out of the way.
// A backup is not a generated file: if restoration itself fails, report its
// location and leave it intact even when intermediates are discarded.
fn publish(
    companions: &[(PathBuf, &Path)],
    ticket: PublicationTicket,
    staged: &Path,
    output: &Path,
    generated: &mut GeneratedNativeFiles,
) -> Result<(), DriverError> {
    let Some(((new, destination), rest)) = companions.split_first() else {
        return rename_native_output(ticket, staged, output);
    };
    let old = if jai_base::if_present(fs::symlink_metadata(destination))
        .map_err(|e| io_error(destination, e))?
        .is_some()
    {
        require_staged_output(destination)?;
        let backup = new.with_file_name(native_namespace("companion", "previous"));
        fs::hard_link(destination, &backup).map_err(|e| io_error(destination, e))?;
        Some(backup)
    } else {
        None
    };
    let result = match fs::rename(new, destination) {
        Ok(()) => {
            let result = publish(rest, ticket, staged, output, generated);
            if result.is_err() {
                let rollback = match &old {
                    Some(path) => fs::rename(path, destination),
                    None => fs::remove_file(destination),
                };
                if let Err(error) = rollback {
                    generated.publish_debug_documents();
                    let mut cause =
                        jai_link::CleanupCause::io(CleanupOperation::RemoveGeneratedFile, &error)
                            .at_resource(destination);
                    cause.message = match old {
                        Some(path) => format!(
                            "cannot restore native companion: {error}; previous file retained at `{}`",
                            path.display()
                        ),
                        None => format!("cannot roll back new native companion: {error}"),
                    };
                    generated.files.record_cleanup(cause);
                }
                return result;
            }
            result
        },
        Err(error) => Err(io_error(destination, error).into()),
    };
    if let Some(path) = old
        && let Err(error) = fs::remove_file(&path)
    {
        record(
            &generated.files,
            CleanupOperation::RemoveGeneratedFile,
            &path,
            &error,
        );
    }
    result
}
