//! Filesystem operations shared by native companion publishers. Claim and
//! retention policy belongs to the publisher; locks protect namespace changes.

#[cfg(unix)]
use std::ffi::OsStr;
#[cfg(unix)]
use std::fs;
use std::fs::{File, OpenOptions};
use std::io;
#[cfg(unix)]
use std::os::{fd::AsFd, unix::fs::MetadataExt};
use std::path::{Path, PathBuf};

use jai_link::{CleanupCause, CleanupOperation, FileCustody};
#[cfg(unix)]
use rustix::fs::{self as fs_at, Mode, OFlags};

#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub(super) use windows::{Directory, FileSnapshot, rename_into_fresh_directory};

/// A lock is temporary when this caller created its pathname. A waiter on
/// the old descriptor must recheck the name after locking, before it can act
/// alongside a later creator. A pre-existing lock file is never removed by an
/// adopter, including one whose original creator terminated unexpectedly.
pub(super) struct PathLock<'a> {
    file: File,
    owned_path: Option<PathBuf>,
    files: &'a FileCustody,
}

impl<'a> PathLock<'a> {
    /// Serialize namespace transitions for one sibling generation.
    pub(super) fn acquire(target: &Path, files: &'a FileCustody) -> io::Result<Self> {
        let mut lock_name = target.file_name().expect("generation basename").to_owned();
        lock_name.push(".lock");
        let path = target.with_file_name(lock_name);
        loop {
            let (file, created) = match create_lock(&path) {
                Ok(file) => (file, true),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                    let Some(file) = jai_base::if_present(open_lock(&path))? else {
                        continue;
                    };
                    (file, false)
                },
                Err(error) => return Err(error),
            };
            // On failure do not unlink a lock inode while another invocation
            // may own it. Report the path rather than pretending it was freed.
            if let Err(error) = file.lock() {
                if created {
                    record(files, CleanupOperation::InspectGeneratedFile, &path, &error);
                }
                return Err(error);
            }
            if !is_bound(&file, &path)? {
                continue;
            }
            if file.metadata()?.len() != 0 {
                return Err(io::Error::other("invalid native publication lock"));
            }
            return Ok(Self {
                file,
                owned_path: created.then_some(path),
                files,
            });
        }
    }
}

impl Drop for PathLock<'_> {
    fn drop(&mut self) {
        let Some(path) = &self.owned_path else {
            return;
        };
        let result = is_bound(&self.file, path).and_then(|bound| {
            if bound {
                remove_lock(&self.file, path, self.files)
            } else {
                Ok(())
            }
        });
        if let Err(error) = result {
            record(
                self.files,
                CleanupOperation::RemoveGeneratedFile,
                path,
                &error,
            );
        }
    }
}

/// Move a complete directory to a fresh name while holding the caller's
/// namespace lock. On filesystems without no-replace rename, reserve the name
/// with exclusive mkdir and replace only that reservation. An interrupted
/// reservation is indistinguishable from a caller's directory on retry.
#[cfg(unix)]
pub(super) fn rename_into_fresh_directory(
    from: &Path,
    to: &Path,
    files: &FileCustody,
) -> io::Result<bool> {
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    {
        use rustix::fs::{CWD, RenameFlags, renameat_with};
        use rustix::io::Errno;
        match renameat_with(CWD, from, CWD, to, RenameFlags::NOREPLACE) {
            Ok(()) => return Ok(true),
            Err(Errno::EXIST) => return Ok(false),
            Err(Errno::INVAL | Errno::OPNOTSUPP | Errno::NOSYS) => {},
            Err(error) => return Err(error.into()),
        }
    }
    match fs::create_dir(to) {
        Ok(()) => {},
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => return Ok(false),
        Err(error) => return Err(error),
    }
    if let Err(error) = fs::rename(from, to) {
        // Only remove the empty reservation, never a potentially installed
        // directory if the filesystem reported an ambiguous rename result.
        if let Err(cleanup) = fs::remove_dir(to)
            && cleanup.kind() != io::ErrorKind::NotFound
        {
            record(
                files,
                CleanupOperation::RemoveGeneratedDirectory,
                to,
                &cleanup,
            );
        }
        return Err(error);
    }
    Ok(true)
}

#[cfg(unix)]
const DIRECTORY: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::NOFOLLOW)
    .union(OFlags::CLOEXEC);

/// A real directory used for relative operations; its final component was not a symlink.
#[cfg(unix)]
pub(super) struct Directory(File);

#[cfg(unix)]
impl Directory {
    pub(super) fn open(path: &Path) -> io::Result<Self> {
        Ok(Self(File::from(fs_at::open(
            path,
            DIRECTORY,
            Mode::empty(),
        )?)))
    }

    pub(super) fn child(&self, name: &str) -> io::Result<Self> {
        Ok(Self(File::from(fs_at::openat(
            &self.0,
            name,
            DIRECTORY,
            Mode::empty(),
        )?)))
    }

    pub(super) fn regular(&self, name: &OsStr) -> io::Result<File> {
        open_regular(&self.0, name, false)
    }

    pub(super) fn create_empty(&self, name: &str) -> io::Result<()> {
        fs_at::openat(
            &self.0,
            name,
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC,
            Mode::RUSR | Mode::WUSR,
        )?;
        Ok(())
    }

    pub(super) fn remove_file(&self, name: &str) -> io::Result<()> {
        Ok(fs_at::unlinkat(&self.0, name, fs_at::AtFlags::empty())?)
    }

    pub(super) fn rename_file(&self, from: &str, to: &str) -> io::Result<()> {
        Ok(fs_at::renameat(&self.0, from, &self.0, to)?)
    }

    pub(super) fn is_current(&self, path: &Path) -> io::Result<bool> {
        is_bound(&self.0, path)
    }

    // Returning true from `matches` ends the scan without reading more entries.
    pub(super) fn any_entry(
        &self,
        mut matches: impl FnMut(&OsStr, bool) -> bool,
    ) -> io::Result<bool> {
        use std::os::unix::ffi::OsStrExt;

        for entry in fs_at::Dir::read_from(&self.0)? {
            let entry = entry?;
            let name = entry.file_name();
            if matches!(name.to_bytes(), b"." | b"..") {
                continue;
            }
            // d_type is not known on every filesystem.
            let kind = entry.file_type();
            let regular = match kind {
                fs_at::FileType::Unknown => {
                    let info = fs_at::statat(&self.0, name, fs_at::AtFlags::SYMLINK_NOFOLLOW)?;
                    fs_at::FileType::from_raw_mode(info.st_mode) == fs_at::FileType::RegularFile
                },
                kind => kind == fs_at::FileType::RegularFile,
            };
            if matches(OsStr::from_bytes(name.to_bytes()), regular) {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// Open an actual regular file without following a symlink or blocking on a FIFO.
#[cfg(unix)]
fn open_regular(directory: impl AsFd, name: &OsStr, write: bool) -> io::Result<File> {
    let access = if write { OFlags::RDWR } else { OFlags::RDONLY };
    let file = File::from(fs_at::openat(
        directory,
        name,
        access | OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK,
        Mode::empty(),
    )?);
    if !file.metadata()?.is_file() {
        return Err(io::Error::other(
            "native publication requires regular files",
        ));
    }
    Ok(file)
}

fn create_lock(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(path)
}

#[cfg(unix)]
fn open_lock(path: &Path) -> io::Result<File> {
    open_regular(fs_at::CWD, path.as_os_str(), true)
}

#[cfg(windows)]
use windows::{is_bound, open_lock, remove_lock};

#[cfg(unix)]
fn remove_lock(_file: &File, path: &Path, _files: &FileCustody) -> io::Result<()> {
    fs::remove_file(path)
}

#[cfg(unix)]
fn is_bound(file: &File, path: &Path) -> io::Result<bool> {
    let held = jai_base::io::file_identity(&file.metadata()?)?;
    let Some(current) = jai_base::if_present(fs::symlink_metadata(path))? else {
        return Ok(false);
    };
    Ok(held == jai_base::io::file_identity(&current)?)
}

/// Metadata witness from the opened file, ignoring access time.
#[cfg(unix)]
#[derive(Debug, PartialEq, Eq)]
pub(super) struct FileSnapshot {
    id: (u64, u64),
    len: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}

#[cfg(unix)]
impl FileSnapshot {
    pub(super) fn read(file: &File) -> io::Result<Self> {
        let meta = file.metadata()?;
        Ok(Self {
            id: jai_base::io::file_identity(&meta)?,
            len: meta.len(),
            modified: (meta.mtime(), meta.mtime_nsec()),
            changed: (meta.ctime(), meta.ctime_nsec()),
        })
    }
}

/// Attach a secondary filesystem failure without replacing the primary outcome.
pub(super) fn record(
    files: &FileCustody,
    operation: CleanupOperation,
    path: &Path,
    error: &io::Error,
) {
    files.record_cleanup(CleanupCause::io(operation, error).at_resource(path));
}
