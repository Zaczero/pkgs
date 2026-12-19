//! Pin debug directories against replacement while using child paths. Unlike
//! `openat`, Windows can deny delete sharing for the directory's lifetime.
//! Keep the generation and custody handles live until the last child operation,
//! then close both before moving their parent under the namespace lock.

use std::ffi::OsStr;
use std::fs::{self, File, OpenOptions};
use std::io;
use std::os::windows::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

use jai_link::FileCustody;
use windows_sys::Win32::Storage::FileSystem::{
    FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS, FILE_FLAG_OPEN_REPARSE_POINT,
    FILE_READ_ATTRIBUTES, FILE_SHARE_READ, FILE_SHARE_WRITE,
};

use super::super::output::native_namespace;

pub(in super::super) struct Directory {
    file: File,
    path: PathBuf,
}

fn reparse(metadata: &fs::Metadata) -> bool {
    metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0
}

impl Directory {
    pub(in super::super) fn open(path: &Path) -> io::Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
            .open(path)?;
        let metadata = file.metadata()?;
        if !metadata.is_dir() || reparse(&metadata) {
            return Err(io::Error::other(
                "native publication requires a real directory",
            ));
        }
        Ok(Self {
            file,
            path: path.to_owned(),
        })
    }

    pub(in super::super) fn child(&self, name: &str) -> io::Result<Self> {
        Self::open(&self.path.join(name))
    }

    pub(in super::super) fn regular(&self, name: &OsStr) -> io::Result<File> {
        let file = OpenOptions::new()
            .read(true)
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .share_mode(FILE_SHARE_READ)
            .open(self.path.join(name))?;
        check_regular(file)
    }

    pub(in super::super) fn create_empty(&self, name: &str) -> io::Result<()> {
        File::create_new(self.path.join(name))?;
        Ok(())
    }

    pub(in super::super) fn remove_file(&self, name: &str) -> io::Result<()> {
        fs::remove_file(self.path.join(name))
    }

    pub(in super::super) fn rename_file(&self, from: &str, to: &str) -> io::Result<()> {
        fs::rename_noreplace(self.path.join(from), self.path.join(to))
    }

    pub(in super::super) fn is_current(&self, path: &Path) -> io::Result<bool> {
        is_bound(&self.file, path)
    }

    pub(in super::super) fn any_entry(
        &self,
        mut matches: impl FnMut(&OsStr, bool) -> bool,
    ) -> io::Result<bool> {
        for entry in fs::read_dir(&self.path)? {
            let entry = entry?;
            let metadata = entry.metadata()?;
            if matches(
                &entry.file_name(),
                metadata.is_file() && !reparse(&metadata),
            ) {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

fn check_regular(file: File) -> io::Result<File> {
    let metadata = file.metadata()?;
    if !metadata.is_file() || reparse(&metadata) {
        return Err(io::Error::other(
            "native publication requires regular files",
        ));
    }
    Ok(file)
}

pub(super) fn open_lock(path: &Path) -> io::Result<File> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    check_regular(file)
}

pub(super) fn is_bound(file: &File, path: &Path) -> io::Result<bool> {
    use jai_base::io::file_identity;
    let current = OpenOptions::new()
        .access_mode(FILE_READ_ATTRIBUTES)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path);
    let Some(current) = jai_base::if_present(current)? else {
        return Ok(false);
    };
    Ok(file_identity(&file.metadata()?)? == file_identity(&current.metadata()?)?)
}

pub(super) fn remove_lock(file: &File, path: &Path, files: &FileCustody) -> io::Result<()> {
    // DeleteFile can leave a delete-pending name until every waiter closes.
    // Move the still-locked entry out of the public namespace first; stale
    // waiters recheck the public binding and retry on the next generation.
    loop {
        let private = path.with_file_name(native_namespace("debug", "lock"));
        match fs::rename_noreplace(path, &private) {
            Ok(()) => {
                if is_bound(file, &private)?
                    && let Err(error) = fs::remove_file(&private)
                {
                    super::record(
                        files,
                        jai_link::CleanupOperation::RemoveGeneratedFile,
                        &private,
                        &error,
                    );
                }
                return Ok(());
            },
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(error) => return Err(error),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(in super::super) struct FileSnapshot {
    id: (u64, u64),
    len: u64,
    modified: u64,
}

impl FileSnapshot {
    pub(in super::super) fn read(file: &File) -> io::Result<Self> {
        let metadata = file.metadata()?;
        Ok(Self {
            id: jai_base::io::file_identity(&metadata)?,
            len: metadata.len(),
            modified: metadata.last_write_time(),
        })
    }
}

pub(in super::super) fn rename_into_fresh_directory(
    from: &Path,
    to: &Path,
    _files: &FileCustody,
) -> io::Result<bool> {
    match fs::rename_noreplace(from, to) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(false),
        Err(error) => Err(error),
    }
}
