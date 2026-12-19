//! Build artifacts, generated intermediate files, and staged output commit.

use std::sync::atomic::{AtomicU64, Ordering};

use super::debug_documents::DebugDocuments;
use super::*;

mod companions;
mod dsym;
mod pe;
pub(super) use companions::link_inputs;
pub(super) use dsym::DsymPublication;
pub(super) use pe::PePublication;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DebugSourceArtifact {
    pub source: jai_base::SourceSnapshotIdentity,
    pub logical_name: String,
    pub path: PathBuf,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NativeBuildArtifact {
    pub output: PathBuf,
    /// Published PE import library for a built-in DLL or exporting EXE link.
    pub import_library: Option<PathBuf>,
    /// Published PDB file (Windows) or dSYM bundle (macOS).
    pub debug_database: Option<PathBuf>,
    pub llvm_ir: Option<PathBuf>,
    pub object: Option<PathBuf>,
    pub startup_object: Option<PathBuf>,
    pub bitcode: Option<PathBuf>,
    pub intermediates: Vec<PathBuf>,
    pub keep_intermediates: bool,
    /// Compiler-produced source companions, excluding references to physical inputs.
    pub debug_sources: Vec<DebugSourceArtifact>,
    pub(super) snapshot_requirements: Vec<jai_runtime_abi::snapshot::Requirement>,
}

static NATIVE_NAMESPACE_SEQUENCE: AtomicU64 = AtomicU64::new(0);

#[derive(Debug)]
pub(super) struct GeneratedNativeFiles {
    directories: Vec<PathBuf>,
    paths: Vec<GeneratedNativeFile>,
    keep: bool,
    documents: DebugDocuments,
    pub(super) files: jai_link::FileCustody,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum GeneratedFileKind {
    Auxiliary,
    DebugArtifact,
}

#[derive(Debug)]
struct GeneratedNativeFile {
    path: PathBuf,
    kind: GeneratedFileKind,
}

/// Allocate a private attempt name, never a public artifact identity.
pub(super) fn native_namespace(stem: &str, kind: &str) -> String {
    let sequence = NATIVE_NAMESPACE_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    format!(".{stem}.jai-{kind}-{}-{sequence}", std::process::id())
}

impl GeneratedNativeFiles {
    pub(super) fn create(
        parent: &Path,
        stem: &str,
        kind: &str,
        keep: bool,
    ) -> std::io::Result<(Self, PathBuf)> {
        let directory = parent.join(native_namespace(stem, kind));
        std::fs::create_dir(&directory)?;
        Ok((
            Self {
                directories: vec![directory.clone()],
                paths: Vec::new(),
                keep,
                documents: DebugDocuments::default(),
                files: jai_link::FileCustody::default(),
            },
            directory,
        ))
    }

    pub(super) fn add(&mut self, mut other: Self) -> Result<(), NativeBuildError> {
        other.files = self.files.clone();
        if !self.documents.adopt(&mut other.documents) {
            return Err(NativeBuildError::Io {
                path: other.directories.first().cloned().unwrap_or_default(),
                message: "retained debug document custody cannot be adopted".into(),
            });
        }
        self.directories.append(&mut other.directories);
        self.paths.append(&mut other.paths);
        Ok(())
    }

    pub(super) fn prepare_debug_document(
        &mut self,
        parent: &Path,
        name: &std::ffi::OsStr,
        source: &[u8],
    ) -> Result<PathBuf, NativeBuildError> {
        self.documents.prepare(parent, name, source, &self.files)
    }

    /// Validate both pending and previously retained companions at a boundary
    /// that exposes a debug-bearing result to another owner.
    pub(super) fn validate_debug_documents(&self) -> Result<(), NativeBuildError> {
        self.documents.validate()
    }

    /// The referencing artifact is public; its source companions are no longer
    /// temporary files, even if a later completion notification is refused.
    pub(super) fn publish_debug_documents(&mut self) {
        self.documents.retain();
    }
    pub(super) fn path(
        &mut self,
        directory: &Path,
        name: impl AsRef<Path>,
        kind: GeneratedFileKind,
    ) -> Result<PathBuf, NativeBuildError> {
        let path = directory.join(name.as_ref());
        #[cfg(windows)]
        if name.as_ref().as_os_str().as_encoded_bytes().contains(&b':') {
            return Err(NativeBuildError::Io {
                path,
                message: "native output requires a filename, not a stream".into(),
            });
        }
        if jai_base::if_present(std::fs::symlink_metadata(&path))
            .map_err(|error| NativeBuildError::Io {
                path: path.clone(),
                message: error.to_string(),
            })?
            .is_some()
        {
            return Err(NativeBuildError::Io {
                path,
                message: "generated output path already exists".into(),
            });
        }
        self.paths.push(GeneratedNativeFile {
            path: path.clone(),
            kind,
        });
        Ok(path)
    }
    pub(super) fn finish(mut self) -> Result<Vec<PathBuf>, NativeBuildError> {
        let mut paths = Vec::new();
        if self.keep {
            for file in &self.paths {
                if file
                    .path
                    .try_exists()
                    .map_err(|error| NativeBuildError::Io {
                        path: file.path.clone(),
                        message: error.to_string(),
                    })?
                {
                    paths.push(file.path.clone());
                }
            }
        }
        let retain =
            self.check_debug_intermediate()
                .map_err(|(path, error)| NativeBuildError::Io {
                    path,
                    message: error.to_string(),
                })?;
        if retain {
            self.validate_debug_documents()?;
        }
        self.documents.settle(retain, &self.files);
        if !self.keep || self.files.is_unknown() {
            self.cleanup();
        }
        self.directories.clear();
        self.paths.clear();
        Ok(paths)
    }
    fn cleanup(&self) {
        cleanup_generated_claims(
            self.paths.iter().map(|file| &file.path),
            self.directories.iter(),
            &self.files,
        );
    }
    fn check_debug_intermediate(&self) -> Result<bool, (PathBuf, std::io::Error)> {
        if self.keep && self.documents.needs_intermediate_check() && !self.files.is_unknown() {
            for file in &self.paths {
                if file.kind != GeneratedFileKind::DebugArtifact {
                    continue;
                }
                if jai_base::if_present(std::fs::metadata(&file.path))
                    .map_err(|error| (file.path.clone(), error))?
                    .is_some_and(|metadata| metadata.is_file())
                {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
    fn settle_debug_documents(&mut self) {
        let retain = match self.check_debug_intermediate() {
            Ok(retain) => retain,
            Err((path, error)) => {
                self.files.record_cleanup(
                    jai_link::CleanupCause::io(
                        jai_link::CleanupOperation::InspectGeneratedFile,
                        &error,
                    )
                    .at_resource(&path),
                );
                true
            },
        };
        self.documents.settle(retain, &self.files);
    }
}

fn cleanup_generated_claims<'a>(
    paths: impl DoubleEndedIterator<Item = &'a PathBuf>,
    directories: impl DoubleEndedIterator<Item = &'a PathBuf>,
    files: &jai_link::FileCustody,
) {
    if files.is_unknown() {
        for path in paths {
            files.retain(path.clone(), jai_link::RetainedPathKind::GeneratedFile);
        }
        for directory in directories {
            files.retain(
                directory.clone(),
                jai_link::RetainedPathKind::GeneratedDirectory,
            );
        }
        return;
    }
    for path in paths.rev() {
        if let Err(error) = std::fs::remove_file(path)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            files.record_cleanup(
                jai_link::CleanupCause::io(jai_link::CleanupOperation::RemoveGeneratedFile, &error)
                    .at_resource(path),
            );
        }
    }
    for directory in directories.rev() {
        if let Err(error) = std::fs::remove_dir(directory)
            && error.kind() != std::io::ErrorKind::NotFound
        {
            files.record_cleanup(
                jai_link::CleanupCause::io(
                    jai_link::CleanupOperation::RemoveGeneratedDirectory,
                    &error,
                )
                .at_resource(directory),
            );
        }
    }
}

impl Drop for GeneratedNativeFiles {
    fn drop(&mut self) {
        self.settle_debug_documents();
        if !self.keep || self.files.is_unknown() {
            self.cleanup();
        }
    }
}

pub(super) fn commit_native_output(
    control: &NativeBuildControl<'_>,
    staged: &Path,
    output: &Path,
    generated: &mut GeneratedNativeFiles,
) -> Result<(), DriverError> {
    require_staged_output(staged)?;
    let ticket = admit_native_publication(control)?;
    generated.validate_debug_documents()?;
    check_destination(control.protected_sources.as_ref(), output)?;
    rename_native_output(ticket, staged, output)?;
    generated.publish_debug_documents();
    Ok(())
}

fn require_staged_output(staged: &Path) -> Result<(), DriverError> {
    let staged_metadata =
        jai_base::if_present(std::fs::symlink_metadata(staged)).map_err(|error| {
            NativeBuildError::Io {
                path: staged.to_owned(),
                message: error.to_string(),
            }
        })?;
    if !staged_metadata.is_some_and(|metadata| {
        #[cfg(windows)]
        {
            use std::os::windows::fs::MetadataExt;

            use windows_sys::Win32::Storage::FileSystem::FILE_ATTRIBUTE_REPARSE_POINT;
            if metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
                return false;
            }
        }
        metadata.is_file()
    }) {
        return Err(NativeBuildError::Io {
            path: staged.to_owned(),
            message: "producer did not create a regular output file".into(),
        }
        .into());
    }
    Ok(())
}

fn check_destination(
    inputs: Option<&jai_session::InvocationSources>,
    output: &Path,
) -> Result<(), DriverError> {
    // Check here, not the output hint: PRE_WRITE and custom links can
    // intervene, and another workspace may have admitted more sources.
    if let Some(inputs) = inputs
        && inputs
            .protects(output)
            .map_err(|error| NativeBuildError::Io {
                path: output.to_owned(),
                message: error.to_string(),
            })?
    {
        return Err(NativeBuildError::Io {
            path: output.to_owned(),
            message: "output would overwrite an input file; choose a different path with `-o`"
                .into(),
        }
        .into());
    }
    Ok(())
}

/// Staging directories are private. Diagnose the requested destination and
/// the parent that blocked staging; inspect ancestors only after an OS error.
#[cold]
pub(super) fn staging_error(
    output: &Path,
    parent: &Path,
    error: std::io::Error,
) -> NativeBuildError {
    use std::io::ErrorKind;
    let message = if matches!(
        error.kind(),
        ErrorKind::AlreadyExists | ErrorKind::NotADirectory
    ) && let Some(file) = parent
        .ancestors()
        .find(|dir| std::fs::metadata(dir).is_ok_and(|meta| !meta.is_dir()))
    {
        format!(
            "cannot create output: `{}` is not a directory",
            file.display()
        )
    } else {
        format!("cannot stage output in `{}`: {error}", parent.display())
    };
    NativeBuildError::Io {
        path: output.to_owned(),
        message,
    }
}

pub(super) fn rename_native_output(
    _ticket: PublicationTicket,
    staged: &Path,
    output: &Path,
) -> Result<(), DriverError> {
    std::fs::rename(staged, output).map_err(|error| NativeBuildError::Io {
        path: output.to_owned(),
        message: if std::fs::symlink_metadata(output).is_ok_and(|meta| meta.is_dir()) {
            "output is a directory; use `-o` with a filename or set `--output-path` to the directory".into()
        } else {
            format!("cannot publish output: {error}")
        },
    })?;
    Ok(())
}

#[cfg(test)]
#[allow(
    clippy::disallowed_methods,
    reason = "fixture assertions use boolean probes for generated paths"
)]
mod tests {
    #[cfg(target_os = "linux")]
    use std::io::BufRead;
    #[cfg(target_os = "linux")]
    use std::os::unix::fs::PermissionsExt;

    use super::*;

    #[cfg(target_os = "linux")]
    fn create_fifo(path: &Path) {
        rustix::fs::mknodat(
            rustix::fs::CWD,
            path,
            rustix::fs::FileType::Fifo,
            rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
            0,
        )
        .unwrap();
    }

    #[test]
    fn missing_generated_directory_is_already_cleaned() {
        let root = jai_test_support::TestRoot::new("missing-generated-directory-cleanup");
        let (generated, directory) =
            GeneratedNativeFiles::create(root.path(), "output", "build", false).unwrap();
        std::fs::remove_dir(&directory).unwrap();
        let files = generated.files.clone();
        drop(generated);
        assert!(files.snapshot().cleanup_causes.is_empty());
    }

    #[test]
    fn debug_companions_follow_produced_retained_artifacts_on_drop_and_finish() {
        for keep in [false, true] {
            for kind in [
                GeneratedFileKind::Auxiliary,
                GeneratedFileKind::DebugArtifact,
            ] {
                for produced in [false, true] {
                    for finish in [false, true] {
                        let root = jai_test_support::TestRoot::new("debug-intermediate-custody");
                        let (mut generated, directory) =
                            GeneratedNativeFiles::create(root.path(), "output", "build", keep)
                                .unwrap();
                        let document = generated
                            .prepare_debug_document(
                                root.path(),
                                std::ffi::OsStr::new("retained.jai"),
                                b"answer :: 97;\n",
                            )
                            .unwrap();
                        let artifact = generated.path(&directory, "artifact", kind).unwrap();
                        if produced {
                            std::fs::write(&artifact, b"produced-artifact-101").unwrap();
                        }
                        if finish {
                            generated.finish().unwrap();
                        } else {
                            drop(generated);
                        }
                        assert_eq!(
                            document.exists(),
                            keep && produced && kind == GeneratedFileKind::DebugArtifact,
                            "keep={keep} kind={kind:?} produced={produced} finish={finish}"
                        );
                        if document.exists() {
                            assert_eq!(std::fs::read(document).unwrap(), b"answer :: 97;\n");
                        }
                        assert_eq!(artifact.exists(), keep && produced);
                    }
                }
            }
        }
    }

    #[test]
    fn equal_debug_documents_share_custody_but_colliding_attempts_do_not() {
        for outcome in ["both failed", "second published", "first published"] {
            let root = jai_test_support::TestRoot::new("coincident-debug-source-claims");
            let (mut first, _) =
                GeneratedNativeFiles::create(root.path(), "first", "build", false).unwrap();
            let (mut second, _) =
                GeneratedNativeFiles::create(root.path(), "second", "build", false).unwrap();
            let name = std::ffi::OsStr::new("generated.jai");
            let bytes = b"answer :: 97;\n";
            let first_document = first
                .prepare_debug_document(root.path(), name, bytes)
                .unwrap();
            let second_document = second
                .prepare_debug_document(root.path(), name, bytes)
                .unwrap();
            assert_eq!(first_document, second_document);
            if outcome == "first published" {
                first.publish_debug_documents();
            }
            if outcome == "second published" {
                // Publication has happened, but the second owner has not yet
                // settled its claim. The first attempt can fail in this gap.
                second.publish_debug_documents();
            }
            let first_files = first.files.clone();
            let second_files = second.files.clone();
            drop(first);
            assert_eq!(std::fs::read(&first_document).unwrap(), bytes);
            drop(second);
            assert!(first_files.snapshot().cleanup_causes.is_empty());
            assert!(second_files.snapshot().cleanup_causes.is_empty());
            if outcome == "both failed" {
                assert!(!first_document.exists());
                assert!(std::fs::read_dir(root.path()).unwrap().next().is_none());
            } else {
                assert_eq!(std::fs::read(&first_document).unwrap(), bytes);
                assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 1);
            }
        }
    }

    #[test]
    fn changing_one_debug_document_preserves_other_coordinates_and_saved_bytes() {
        let root = jai_test_support::TestRoot::new("independent-debug-source-revisions");
        let (mut first, _) =
            GeneratedNativeFiles::create(root.path(), "first", "build", false).unwrap();
        let (mut second, _) =
            GeneratedNativeFiles::create(root.path(), "second", "build", false).unwrap();
        let generated = std::ffi::OsStr::new("generated.jai");
        let authored = std::ffi::OsStr::new("authored.jai");
        let original = first
            .prepare_debug_document(root.path(), generated, b"first\n")
            .unwrap();
        let unchanged = first
            .prepare_debug_document(root.path(), authored, b"shared\n")
            .unwrap();
        first.publish_debug_documents();
        first.finish().unwrap();
        let reused = second
            .prepare_debug_document(root.path(), authored, b"shared\n")
            .unwrap();
        let replacement = second
            .prepare_debug_document(root.path(), generated, b"second\n")
            .unwrap();
        assert_eq!(reused, unchanged);
        assert_ne!(replacement, original);
        second.publish_debug_documents();
        second.finish().unwrap();
        assert_eq!(std::fs::read(&unchanged).unwrap(), b"shared\n");
        assert_eq!(std::fs::read(&original).unwrap(), b"first\n");
        assert_eq!(std::fs::read(&replacement).unwrap(), b"second\n");
        assert_eq!(std::fs::read_dir(root.path()).unwrap().count(), 3);
    }

    #[test]
    fn debug_source_refuses_mismatched_bytes_without_removing_the_source() {
        let root = jai_test_support::TestRoot::new("debug-source-refusal");
        let name = std::ffi::OsStr::new("generated.jai");
        let (mut first, _) =
            GeneratedNativeFiles::create(root.path(), "first", "build", false).unwrap();
        let document = first
            .prepare_debug_document(root.path(), name, b"selected\n")
            .unwrap();
        first.publish_debug_documents();
        first.finish().unwrap();
        std::fs::write(&document, b"mismatch\n").unwrap();
        let (mut second, _) =
            GeneratedNativeFiles::create(root.path(), "second", "build", false).unwrap();
        let mismatch = second
            .prepare_debug_document(root.path(), name, b"selected\n")
            .unwrap_err();
        assert!(
            mismatch
                .rendered_message()
                .contains("does not match selected bytes")
        );
        assert_eq!(std::fs::read(&document).unwrap(), b"mismatch\n");

        #[cfg(unix)]
        {
            let caller = root.join("caller.jai");
            std::fs::write(&caller, b"selected\n").unwrap();
            std::fs::remove_file(&document).unwrap();
            std::os::unix::fs::symlink(&caller, &document).unwrap();
            let symlink = second
                .prepare_debug_document(root.path(), name, b"selected\n")
                .unwrap_err();
            assert!(matches!(symlink, NativeBuildError::Io { path, .. } if path == document));
            assert_eq!(std::fs::read_link(&document).unwrap(), caller);
            assert_eq!(std::fs::read(&caller).unwrap(), b"selected\n");

            let stable_directory = document.parent().unwrap();
            let saved = root.join("displaced");
            std::fs::rename(stable_directory, &saved).unwrap();
            std::fs::create_dir(stable_directory).unwrap();
            let incomplete = second
                .prepare_debug_document(root.path(), name, b"selected\n")
                .unwrap_err();
            assert!(matches!(incomplete, NativeBuildError::Io { path, .. } if path == document));
            drop(second);
            assert!(
                std::fs::read_dir(stable_directory)
                    .unwrap()
                    .next()
                    .is_none()
            );
            assert_eq!(std::fs::read_link(saved.join(name)).unwrap(), caller);
        }
    }

    #[test]
    fn last_failed_debug_claim_preserves_a_replacement_source_file() {
        let root = jai_test_support::TestRoot::new("debug-source-replaced-before-cleanup");
        let (mut attempt, _) =
            GeneratedNativeFiles::create(root.path(), "attempt", "build", false).unwrap();
        let document = attempt
            .prepare_debug_document(
                root.path(),
                std::ffi::OsStr::new("generated.jai"),
                b"original\n",
            )
            .unwrap();
        let caller = root.join("caller.jai");
        std::fs::write(&caller, b"replaced\n").unwrap();
        std::fs::rename(caller, &document).unwrap();
        let files = attempt.files.clone();
        drop(attempt);
        assert_eq!(std::fs::read(&document).unwrap(), b"replaced\n");
        assert!(files.snapshot().cleanup_causes.iter().any(|cause| {
            cause.resource.as_deref() == Some(document.as_path())
                && cause.message.contains("changed since admission")
        }));
    }

    #[test]
    fn existing_debug_lock_is_borrowed_and_not_removed() {
        let root = jai_test_support::TestRoot::new("debug-borrow-lock");
        let target = root.join("generation");
        let path = root.join("generation.lock");
        std::fs::File::create_new(&path).unwrap();
        let files = jai_link::FileCustody::default();
        let lock = crate::native::publication_fs::PathLock::acquire(&target, &files).unwrap();
        drop(lock);
        assert_eq!(std::fs::read(path).unwrap(), b"");
        assert!(files.snapshot().cleanup_causes.is_empty());
    }

    #[test]
    fn changed_debug_source_prevents_publication_and_survives_rollback() {
        let root = jai_test_support::TestRoot::new("debug-changed-before-publication");
        let output = root.join("old program.exe");
        std::fs::write(&output, b"old").unwrap();
        let (mut owner, directory) =
            GeneratedNativeFiles::create(root.path(), "build", "output", false).unwrap();
        let staged = owner
            .path(&directory, "staged", GeneratedFileKind::DebugArtifact)
            .unwrap();
        std::fs::write(&staged, b"new").unwrap();
        let document = owner
            .prepare_debug_document(
                root.path(),
                std::ffi::OsStr::new("λ source.jai"),
                b"initial",
            )
            .unwrap();
        #[cfg(windows)]
        let modified = std::fs::metadata(&document).unwrap().modified().unwrap();
        std::fs::write(&document, b"changed").unwrap();
        #[cfg(windows)]
        std::fs::OpenOptions::new()
            .write(true)
            .open(&document)
            .unwrap()
            .set_modified(modified)
            .unwrap();
        let error =
            commit_native_output(&NativeBuildControl::default(), &staged, &output, &mut owner)
                .unwrap_err();
        assert!(
            matches!(error, DriverError::NativeBuild(NativeBuildError::Io {path, message})
            if path == document && message.contains("changed since admission"))
        );
        drop(owner);
        assert_eq!(std::fs::read(output).unwrap(), b"old");
        assert_eq!(std::fs::read(document).unwrap(), b"changed");
        assert!(!staged.exists());
    }

    #[cfg(windows)]
    #[test]
    fn output_denied_delete_sharing_keeps_the_old_program_and_rolls_back_companions() {
        use std::os::windows::fs::OpenOptionsExt;

        use windows_sys::Win32::Storage::FileSystem::FILE_SHARE_READ;

        let root = jai_test_support::TestRoot::new("output-in-use");
        let output = root.join("程序 1.exe");
        std::fs::write(&output, b"old").unwrap();
        let reader = std::fs::OpenOptions::new()
            .read(true)
            .share_mode(FILE_SHARE_READ)
            .open(&output)
            .unwrap();
        let (mut owner, directory) =
            GeneratedNativeFiles::create(root.path(), "build", "output", false).unwrap();
        let staged = owner
            .path(&directory, "staged", GeneratedFileKind::DebugArtifact)
            .unwrap();
        std::fs::write(&staged, b"new").unwrap();
        let document = owner
            .prepare_debug_document(root.path(), std::ffi::OsStr::new("来源.jai"), b"selected")
            .unwrap();
        owner.validate_debug_documents().unwrap();
        let error =
            commit_native_output(&NativeBuildControl::default(), &staged, &output, &mut owner)
                .unwrap_err();
        assert!(
            matches!(error, DriverError::NativeBuild(NativeBuildError::Io {path, message})
            if path == output && message.contains("cannot publish output:"))
        );
        let files = owner.files.clone();
        drop(owner);
        assert!(files.snapshot().cleanup_causes.is_empty());
        assert_eq!(std::fs::read(output).unwrap(), b"old");
        assert!(!staged.exists());
        assert!(!document.exists());
        drop(reader);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn unknown_actual_child_wait_retains_unique_generated_files_on_return_and_unwind() {
        for keep in [false, true] {
            let root = jai_test_support::TestRoot::new("native-unknown-file-custody");
            let files = jai_link::FileCustody::default();
            let (mut generated, directory) =
                GeneratedNativeFiles::create(root.path(), "owned", "test", keep).unwrap();
            generated.files = files.clone();
            let staged = generated
                .path(&directory, "staged", GeneratedFileKind::Auxiliary)
                .unwrap();
            let document = generated
                .prepare_debug_document(
                    root.path(),
                    std::ffi::OsStr::new("unpublished.jai"),
                    b"pending-source-71",
                )
                .unwrap();
            let caller = root.join("caller-owned");
            std::fs::write(&caller, b"caller-83").unwrap();
            let ready = root.join("ready");
            create_fifo(&ready);
            let tool = root.join("producer");
            let quote =
                |path: &Path| format!("'{}'", path.to_string_lossy().replace('\'', "'\\''"));
            std::fs::write(
                &tool,
                format!(
                    "#!/bin/sh\nprintf '%s\\n' \"$$\" > {}\nprintf staged-47 > {}\nexit 0\n",
                    quote(&ready),
                    quote(&staged),
                ),
            )
            .unwrap();
            std::fs::set_permissions(&tool, std::fs::Permissions::from_mode(0o755)).unwrap();
            let (canceller, mut cancellation) = jai_link::link_cancellation();
            let mut observer = |event| {
                if matches!(event, jai_link::LinkerProcessEvent::Starting(_)) {
                    let mut line = String::new();
                    std::io::BufReader::new(std::fs::File::open(&ready).unwrap())
                        .read_line(&mut line)
                        .unwrap();
                    let pid = rustix::process::Pid::from_raw(line.trim().parse().unwrap()).unwrap();
                    // Deliberately violate sole wait ownership to reach real ECHILD.
                    let (_, status) =
                        rustix::process::waitpid(Some(pid), rustix::process::WaitOptions::empty())
                            .unwrap()
                            .unwrap();
                    assert_eq!(status.exit_status(), Some(0));
                }
                Ok(())
            };
            let mut plan = jai_link::LinkPlan::new(
                jai_link::OutputKind::Relocatable,
                &staged,
                jai_semantic_model::FrozenTarget::default(),
            );
            plan.objects.push(root.join("input.o"));
            let error = jai_link::LldLinker::new(&tool)
                .link_with_control(&plan, jai_link::LinkControl {
                    cancellation: Some(&mut cancellation),
                    observer: Some(&mut observer),
                    files: files.clone(),
                })
                .unwrap_err();
            assert!(matches!(error.primary(), jai_link::LinkError::Driver {
                operation: "wait for linker process",
                ..
            }));
            assert!(error.cleanup().unwrap().unknown.is_some());
            canceller.cancel().unwrap();
            let payload = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _owned = generated;
                std::panic::panic_any(String::from("retained-owner-unwind"));
            }))
            .unwrap_err();
            assert_eq!(
                payload.downcast_ref::<String>().map(String::as_str),
                Some("retained-owner-unwind")
            );
            assert_eq!(std::fs::read(&staged).unwrap(), b"staged-47");
            assert_eq!(std::fs::read(&document).unwrap(), b"pending-source-71");
            assert_eq!(std::fs::read(caller).unwrap(), b"caller-83");
            let report = files.snapshot();
            assert!(report.retained.iter().any(|path| path.path == staged));
            assert!(report.retained.iter().any(|path| path.path == directory));
            assert!(report.retained.iter().any(|path| path.path == document));
        }
    }
}
