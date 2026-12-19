//! Stable debugger source paths and their cross-invocation custody.
//!
//! Cooperating builds never rewrite source bytes. Each document carries either
//! a permanent retention marker or a claim for every build that can still
//! expose a dependent artifact. The last failed claimant may retire it. Lock
//! only claim transitions, never code generation, linking or user code.

use std::ffi::{OsStr, OsString};
use std::fs::OpenOptions;
use std::io::{Read, Write};
use std::path::Component;
use std::{fs, io};

use jai_link::{CleanupOperation, FileCustody, RetainedPathKind};

use super::publication_fs::{
    Directory, FileSnapshot, PathLock, record, rename_into_fresh_directory,
};
use super::*;

const RETAINED: &str = "retained";

/// Keeps the exact bytes referenced by native debug artifacts readable while
/// their publication outcome is still pending.
#[derive(Debug, Default)]
pub(super) struct DebugDocuments {
    claims: Vec<AdmittedDocument>,
    retained: bool,
}

impl DebugDocuments {
    /// Adopt another pending owner's claims, leaving it with nothing to settle.
    pub(super) fn adopt(&mut self, other: &mut Self) -> bool {
        if self.retained || other.retained {
            return false;
        }
        self.claims.append(&mut other.claims);
        true
    }

    /// A pending claim may still be needed by a produced intermediate.
    pub(super) fn needs_intermediate_check(&self) -> bool {
        !self.retained && self.claims.iter().any(|claim| claim.token.is_some())
    }

    /// Acquire a readable source with a fixed reference independent of the
    /// attempt name, source allocation order and sibling documents.
    pub(super) fn prepare(
        &mut self,
        parent: &Path,
        name: &OsStr,
        source: &[u8],
        files: &FileCustody,
    ) -> Result<PathBuf, NativeBuildError> {
        if self.retained {
            return Err(debug_io(
                parent,
                io::Error::other("debugger sources are already published"),
            ));
        }
        let path = Path::new(name);
        if !matches!(path.components().next(), Some(Component::Normal(part)) if part == name) {
            return Err(debug_io(
                path,
                io::Error::other("invalid debugger source basename"),
            ));
        }
        #[cfg(windows)]
        if name.as_encoded_bytes().contains(&b':') {
            return Err(debug_io(
                path,
                io::Error::other("a debugger source cannot be a named stream"),
            ));
        }
        let parent = fs::canonicalize(parent).map_err(|error| debug_io(parent, error))?;
        let digest = blake3::hash(source);
        let mut hash = blake3::Hasher::new_derive_key("RJAI native debug companion");
        hash.update(digest.as_bytes());
        hash.update(name.as_encoded_bytes());
        let directory = parent.join(format!(".jai-source-{}", hash.finalize().to_hex()));
        let path = directory.join(name);
        let metadata = if name == ".jai-custody"
            || (cfg!(any(windows, target_os = "macos"))
                && name
                    .as_encoded_bytes()
                    .eq_ignore_ascii_case(b".jai-custody"))
        {
            ".jai-custody-alt"
        } else {
            ".jai-custody"
        };
        let document = DocumentPath {
            directory,
            name: name.to_owned(),
            digest,
            metadata,
        };
        self.claims.push(
            document
                .acquire(source, files)
                .map_err(|error| debug_io(&path, error))?,
        );
        Ok(path)
    }

    /// Check all source bindings, including reused retained documents, before
    /// exposing or adopting any artifact which depends on them.
    pub(super) fn validate(&self) -> Result<(), NativeBuildError> {
        for claim in &self.claims {
            claim
                .validate()
                .map_err(|error| debug_io(&claim.document.path(), error))?;
        }
        Ok(())
    }

    /// Once a dependent artifact is public, none of these claims can take the
    /// discard path, even on a later error or unwind.
    pub(super) fn retain(&mut self) {
        self.retained = true;
    }

    /// Resolve the claims. On any failed retention transition, do not try to
    /// release the claim: the still-present claim also protects the source.
    pub(super) fn settle(&mut self, retain: bool, files: &FileCustody) {
        for claim in self.claims.drain(..).rev() {
            if files.is_unknown() {
                files.retain(claim.document.path(), RetainedPathKind::GeneratedFile);
                files.retain(
                    claim.document.directory.clone(),
                    RetainedPathKind::GeneratedDirectory,
                );
                // Preserve the claim itself along with other unknown backing.
                continue;
            }
            if let Some(token) = &claim.token
                && let Err(error) =
                    claim
                        .document
                        .settle(token, &claim.source, self.retained || retain, files)
            {
                record(
                    files,
                    CleanupOperation::InspectGeneratedFile,
                    &claim.document.path(),
                    &error,
                );
            }
        }
    }
}

/// The stable namespace and the selected basename within it.
#[derive(Debug)]
struct DocumentPath {
    directory: PathBuf,
    name: OsString,
    digest: blake3::Hash,
    metadata: &'static str,
}

/// The source witness is needed even if no token is required because an
/// earlier build retained this source. Neither keeps a descriptor open.
#[derive(Debug)]
struct AdmittedDocument {
    document: DocumentPath,
    token: Option<String>,
    source: FileSnapshot,
}

impl AdmittedDocument {
    fn validate(&self) -> io::Result<()> {
        let directory = Directory::open(&self.document.directory)?;
        self.document.check_source(&directory, &self.source)
    }
}

impl DocumentPath {
    fn path(&self) -> PathBuf {
        self.directory.join(&self.name)
    }

    fn open_bound_source(
        &self,
        directory: &Directory,
        source: &FileSnapshot,
    ) -> io::Result<fs::File> {
        let file = directory.regular(&self.name)?;
        let current = FileSnapshot::read(&file)?;
        if *source != current {
            return Err(io::Error::other("debug source changed since admission"));
        }
        Ok(file)
    }

    fn check_source(&self, directory: &Directory, source: &FileSnapshot) -> io::Result<()> {
        let file = self.open_bound_source(directory, source)?;
        // Same-length edits within a single filesystem clock tick can leave
        // even Unix ctime unchanged. Authenticate the opened file against the
        // digest already used to name it before publication or retirement.
        if blake3::Hasher::new().update_reader(&file)?.finalize() != self.digest {
            return Err(io::Error::other("debug source changed since admission"));
        }
        Ok(())
    }

    fn acquire(self, source: &[u8], files: &FileCustody) -> io::Result<AdmittedDocument> {
        loop {
            // Windows directory retirement can be refused while a descendant
            // is open. Coordinate authentication with retirement there, rather
            // than letting a cooperating reader cause a sharing failure.
            #[cfg(windows)]
            let admission_lock = self.lock(files)?;
            if let Some(directory) = jai_base::if_present(Directory::open(&self.directory))? {
                // On Unix authenticate outside the short lock. The last failed claimant
                // can meanwhile detach this generation; rebind before adopting.
                let text = read_source(&directory, &self.name, source);
                #[cfg(unix)]
                let _lock = self.lock(files)?;
                if !directory.is_current(&self.directory)? {
                    continue;
                }
                let snapshot = text?;
                // On Unix read_source already checked every byte outside the
                // lock. Only rebind here; don't serialize a second full read.
                #[cfg(unix)]
                self.open_bound_source(&directory, &snapshot)?;
                #[cfg(windows)]
                self.check_source(&directory, &snapshot)?;
                let custody = directory.child(self.metadata)?;
                let token = if is_retained(&custody)? {
                    None
                } else {
                    if !has_claim(&custody, None)? {
                        return Err(io::Error::other("debug source has no custody claim"));
                    }
                    Some(reserve_debug_name(|name| custody.create_empty(name))?)
                };
                return Ok(AdmittedDocument {
                    document: self,
                    token,
                    source: snapshot,
                });
            }

            #[cfg(windows)]
            drop(admission_lock);
            let token =
                reserve_debug_name(|name| fs::create_dir(self.directory.with_file_name(name)))?;
            let scratch = self.directory.with_file_name(&token);
            let result: io::Result<Option<FileSnapshot>> = (|| {
                let metadata = scratch.join(self.metadata);
                fs::create_dir(&metadata)?;
                create_empty(&metadata.join(&token))?;
                let mut text = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(scratch.join(&self.name))?;
                text.write_all(source)?;
                #[cfg(unix)]
                let snapshot = FileSnapshot::read(&text)?;
                drop(text);
                // Windows may update the last-write timestamp only after
                // closing the writer; take the witness from a fresh reader.
                #[cfg(windows)]
                let snapshot = {
                    let directory = Directory::open(&scratch)?;
                    FileSnapshot::read(&directory.regular(&self.name)?)?
                };
                let _lock = self.lock(files)?;
                Ok(
                    rename_into_fresh_directory(&scratch, &self.directory, files)?
                        .then_some(snapshot),
                )
            })();
            match result {
                Ok(Some(snapshot)) => {
                    return Ok(AdmittedDocument {
                        document: self,
                        token: Some(token),
                        source: snapshot,
                    });
                },
                result => {
                    self.clean_scratch(files, &scratch, &token);
                    // A competing entry won. Bind and authenticate it instead
                    // of replacing any of its files, or retry if it retired.
                    result?;
                },
            }
        }
    }

    fn lock<'a>(&self, files: &'a FileCustody) -> io::Result<PathLock<'a>> {
        PathLock::acquire(&self.directory, files)
    }

    fn settle(
        &self,
        token: &str,
        source: &FileSnapshot,
        retain: bool,
        files: &FileCustody,
    ) -> io::Result<()> {
        let lock = self.lock(files)?;
        let directory = Directory::open(&self.directory)?;
        let custody = directory.child(self.metadata)?;
        let claim = custody.regular(OsStr::new(token))?;
        if claim.metadata()?.len() != 0 {
            return Err(io::Error::other("invalid debugger source claim"));
        }
        drop(claim);
        if retain {
            // Do not convert a pending claim for a changed/missing source into
            // evidence of retention. A failed validation leaves the claim in place.
            self.check_source(&directory, source)?;
        }
        if is_retained(&custody)? || (!retain && has_claim(&custody, Some(token))?) {
            custody.remove_file(token)?;
            return Ok(());
        }
        if retain {
            custody.rename_file(token, RETAINED)?;
            return Ok(());
        }
        self.check_source(&directory, source)?;
        if contains_other_entries(&directory, &self.name, self.metadata)? {
            return Err(io::Error::other(
                "debug source directory has unowned entries",
            ));
        }
        #[cfg(windows)]
        {
            drop(custody);
            drop(directory);
        }
        // Unbind the generation into an exclusively selected private name
        // before deleting any source. Stale scratch is never overwritten.
        let retirement = reserve_debug_name(|name| {
            if rename_into_fresh_directory(
                &self.directory,
                &self.directory.with_file_name(name),
                files,
            )? {
                Ok(())
            } else {
                Err(io::ErrorKind::AlreadyExists.into())
            }
        })?;
        drop(lock);
        self.clean_scratch(files, &self.directory.with_file_name(retirement), token);
        Ok(())
    }

    fn clean_scratch(&self, files: &FileCustody, scratch: &Path, token: &str) {
        let metadata = scratch.join(self.metadata);
        for path in [scratch.join(&self.name), metadata.join(token)] {
            if let Err(error) = fs::remove_file(&path)
                && error.kind() != io::ErrorKind::NotFound
            {
                record(files, CleanupOperation::RemoveGeneratedFile, &path, &error);
            }
        }
        for path in [&metadata, scratch] {
            if let Err(error) = fs::remove_dir(path)
                && error.kind() != io::ErrorKind::NotFound
            {
                record(
                    files,
                    CleanupOperation::RemoveGeneratedDirectory,
                    path,
                    &error,
                );
            }
        }
    }
}

/// Reserve an attempt name exclusively; process-ID reuse cannot steal a
/// stale claim or a staging directory left by an interrupted invocation.
fn reserve_debug_name(mut reserve: impl FnMut(&str) -> io::Result<()>) -> io::Result<String> {
    loop {
        let name = super::output::native_namespace("debug", "source");
        match reserve(&name) {
            Ok(()) => return Ok(name),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
}

fn is_retained(custody: &Directory) -> io::Result<bool> {
    match jai_base::if_present(custody.regular(OsStr::new(RETAINED)))? {
        Some(marker) if marker.metadata()?.len() == 0 => Ok(true),
        Some(_) => Err(io::Error::other("invalid debug source retention marker")),
        None => Ok(false),
    }
}

fn has_claim(custody: &Directory, except: Option<&str>) -> io::Result<bool> {
    custody.any_entry(|name, regular| {
        if let Some(except) = except {
            // Unknown entries prevent removal rather than granting it.
            name != except
        } else {
            regular && name.as_encoded_bytes().starts_with(b".debug.jai-source-")
        }
    })
}

fn contains_other_entries(
    directory: &Directory,
    source: &OsStr,
    custody: &str,
) -> io::Result<bool> {
    directory.any_entry(|name, _| name != source && name != custody)
}

fn create_empty(path: &Path) -> io::Result<()> {
    OpenOptions::new().write(true).create_new(true).open(path)?;
    Ok(())
}

fn read_source(directory: &Directory, name: &OsStr, source: &[u8]) -> io::Result<FileSnapshot> {
    let mut file = directory.regular(name)?;
    let before = FileSnapshot::read(&file)?;
    let mut buffer = [0_u8; 8192];
    for expected in source.chunks(buffer.len()) {
        let chunk = &mut buffer[..expected.len()];
        file.read_exact(chunk)?;
        if chunk != expected {
            return Err(io::Error::other(
                "existing debug source does not match selected bytes",
            ));
        }
    }
    if file.read(&mut buffer[..1])? != 0 || before != FileSnapshot::read(&file)? {
        return Err(io::Error::other(
            "existing debug source does not match selected bytes",
        ));
    }
    Ok(before)
}

fn debug_io(path: &Path, error: io::Error) -> NativeBuildError {
    NativeBuildError::Io {
        path: path.to_owned(),
        message: error.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matching_metadata_does_not_authorize_changed_debug_bytes() {
        let root = jai_test_support::TestRoot::new("debug-source-same-tick");
        let files = FileCustody::default();
        let mut documents = DebugDocuments::default();
        let path = documents
            .prepare(root.path(), OsStr::new("generated.jai"), b"initial", &files)
            .unwrap();
        documents.validate().unwrap();
        fs::write(&path, b"changed").unwrap();
        // Model a clock collision deterministically, even on a filesystem
        // which updated ctime. Keep the actual admitted content witness.
        documents.claims[0].source = FileSnapshot::read(&fs::File::open(&path).unwrap()).unwrap();
        assert!(
            matches!(documents.validate(), Err(NativeBuildError::Io { path: failed, message })
            if failed == path && message.contains("changed since admission"))
        );
        documents.settle(false, &files);
        assert_eq!(fs::read(path).unwrap(), b"changed");
    }
}
