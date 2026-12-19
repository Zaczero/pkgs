use std::collections::BTreeMap;
use std::ffi::CString;
use std::io::{Read, Write};
use std::os::fd::IntoRawFd;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use rustix::fd::{AsFd, BorrowedFd, OwnedFd};
use rustix::fs::{AtFlags, Dir, FileType, Mode, OFlags};

use crate::{FileIdentity, ProviderCleanupFailure, ProviderError};

const DIRECTORY_FLAGS: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::CLOEXEC)
    .union(OFlags::NOFOLLOW);

/// The empty internal path borrows the pinned root; only a child needs an owned descriptor.
enum DirRef<'a> {
    Root(BorrowedFd<'a>),
    Child(OwnedFd),
}

impl AsFd for DirRef<'_> {
    fn as_fd(&self) -> BorrowedFd<'_> {
        match self {
            Self::Root(fd) => *fd,
            Self::Child(fd) => fd.as_fd(),
        }
    }
}

fn open_child_directory(
    parent: impl AsFd,
    name: impl rustix::path::Arg,
) -> rustix::io::Result<OwnedFd> {
    rustix::fs::openat(parent, name, DIRECTORY_FLAGS, Mode::empty())
}

/// Walk a validated relative path one component at a time without resolving symlinks.
fn descend<'a>(root: BorrowedFd<'a>, dirs: &Path) -> rustix::io::Result<DirRef<'a>> {
    let mut current = DirRef::Root(root);
    for component in dirs.components() {
        let Component::Normal(name) = component else {
            return Err(rustix::io::Errno::INVAL);
        };
        current = DirRef::Child(open_child_directory(&current, name)?);
    }
    Ok(current)
}

pub(crate) struct SourceDirectory {
    path: PathBuf,
    fd: OwnedFd,
}

impl SourceDirectory {
    pub(crate) fn open(path: &Path) -> Result<Self, ProviderError> {
        let path = if path.is_absolute() {
            path.to_owned()
        } else {
            std::env::current_dir()
                .map_err(|error| ProviderError::input_io(path.to_owned(), error))?
                .join(path)
        };
        let mut fd = rustix::fs::open(Path::new("/"), DIRECTORY_FLAGS, Mode::empty())
            .map_err(|errno| descriptor_error(Path::new("/"), "open source directory", errno))?;
        let mut normalized = PathBuf::from("/");
        for component in path.components() {
            match component {
                Component::RootDir | Component::CurDir => {},
                Component::ParentDir => {
                    fd = open_child_directory(&fd, "..")
                        .map_err(|errno| descriptor_error(&path, "open source parent", errno))?;
                    normalized.pop();
                },
                Component::Normal(name) => {
                    fd = open_child_directory(&fd, name).map_err(|errno| {
                        descriptor_error(&normalized.join(name), "open source directory", errno)
                    })?;
                    normalized.push(name);
                },
                Component::Prefix(_) => {
                    return Err(ProviderError::new(format!(
                        "provider source directory is not a POSIX path: {}",
                        path.display()
                    )));
                },
            }
            require_file_type(&fd, FileType::Directory, &normalized, "source directory")?;
        }
        Ok(Self {
            path: normalized,
            fd,
        })
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn read_regular_file(&self, relative: &Path) -> Result<Vec<u8>, ProviderError> {
        read_regular_file(&self.path, self.fd.as_fd(), relative)
    }

    pub(crate) fn list_regular_files(
        &self,
        relative: &Path,
    ) -> Result<Vec<PathBuf>, ProviderError> {
        if !relative.as_os_str().is_empty() {
            super::validate_relative(relative)?;
        }
        let directory = descend(self.fd.as_fd(), relative).map_err(|errno| {
            descriptor_error(
                &self.path.join(relative),
                "open source directory component",
                errno,
            )
        })?;
        let mut paths = Vec::new();
        list_directory(directory, Path::new(""), &mut paths)?;
        paths.sort();
        Ok(paths)
    }
}

pub(crate) struct OwnedProviderFiles {
    root: PathBuf,
    root_name: CString,
    parent_fd: OwnedFd,
    root_fd: OwnedFd,
    created_files: Vec<PathBuf>,
    created_directories: Vec<PathBuf>,
    file_ids: BTreeMap<PathBuf, [u8; 32]>,
    preserved: AtomicBool,
    cleaned: bool,
}

impl std::fmt::Debug for OwnedProviderFiles {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OwnedProviderFiles")
            .field("root", &self.root)
            .field("file_count", &self.created_files.len())
            .field("preserved", &self.preserved.load(Ordering::Relaxed))
            .finish()
    }
}

impl OwnedProviderFiles {
    pub(crate) fn create(parent: &Path) -> Result<Self, ProviderError> {
        let parent_directory = SourceDirectory::open(parent)?;
        let parent_path = parent_directory.path;
        let parent_fd = parent_directory.fd;
        static NEXT: AtomicU64 = AtomicU64::new(0);
        loop {
            let name = format!(
                ".jai-provider-inputs-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            );
            let c_name = CString::new(name.as_bytes()).expect("generated image name has no NUL");
            match rustix::fs::mkdirat(&parent_fd, &c_name, Mode::from_raw_mode(0o700)) {
                Ok(()) => {
                    let root = parent_path.join(&name);
                    let root_fd = match rustix::fs::openat(
                        &parent_fd,
                        &c_name,
                        DIRECTORY_FLAGS,
                        Mode::empty(),
                    ) {
                        Ok(fd) => fd,
                        Err(errno) => {
                            let cleanup =
                                rustix::fs::unlinkat(&parent_fd, &c_name, AtFlags::REMOVEDIR);
                            let mut error =
                                descriptor_error(&root, "open private provider image", errno);
                            if let Err(cleanup_errno) = cleanup {
                                error.cleanup.push(ProviderCleanupFailure {
                                    path: root.clone(),
                                    raw_code: cleanup_errno.raw_os_error(),
                                    message: format!(
                                        "cannot remove image directory: {cleanup_errno}"
                                    ),
                                });
                            }
                            return Err(error);
                        },
                    };
                    if let Err(errno) = rustix::fs::fchmod(&root_fd, Mode::from_raw_mode(0o700)) {
                        let cleanup = rustix::fs::unlinkat(&parent_fd, &c_name, AtFlags::REMOVEDIR);
                        let mut error = descriptor_error(
                            &root,
                            "set private provider image permissions",
                            errno,
                        );
                        if let Err(cleanup_errno) = cleanup {
                            error.cleanup.push(ProviderCleanupFailure {
                                path: root.clone(),
                                raw_code: cleanup_errno.raw_os_error(),
                                message: format!(
                                    "cannot remove image directory after permission failure: {cleanup_errno}"
                                ),
                            });
                        }
                        return Err(error);
                    }
                    return Ok(Self {
                        root,
                        root_name: c_name,
                        parent_fd,
                        root_fd,
                        created_files: Vec::new(),
                        created_directories: Vec::new(),
                        file_ids: BTreeMap::new(),
                        preserved: AtomicBool::new(false),
                        cleaned: false,
                    });
                },
                Err(rustix::io::Errno::EXIST) => continue,
                Err(errno) => {
                    return Err(descriptor_error(
                        &parent_path,
                        "create private provider image",
                        errno,
                    ));
                },
            }
        }
    }

    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    pub(crate) fn path(&self, relative: &Path) -> PathBuf {
        self.root.join(relative)
    }

    pub(crate) fn read_regular_file(&self, relative: &Path) -> Result<Vec<u8>, ProviderError> {
        read_regular_file(&self.root, self.root_fd.as_fd(), relative)
    }

    pub(crate) fn require_regular_file(&self, relative: &Path) -> Result<PathBuf, ProviderError> {
        super::validate_relative(relative)?;
        let (parent, name) = open_parent(&self.root, self.root_fd.as_fd(), relative)?;
        let path = self.path(relative);
        let fd = rustix::fs::openat(
            &parent,
            &name,
            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
            Mode::empty(),
        )
        .map_err(|errno| descriptor_error(&path, "open owned provider image file", errno))?;
        require_file_type(
            &fd,
            FileType::RegularFile,
            &path,
            "owned provider image file",
        )?;
        Ok(path)
    }

    pub(crate) fn cleanup(&mut self) -> Vec<ProviderCleanupFailure> {
        if self.cleaned || self.preserved.load(Ordering::Relaxed) {
            return Vec::new();
        }
        let mut failures = Vec::new();
        let mut remaining_files = Vec::new();
        for path in std::mem::take(&mut self.created_files).into_iter().rev() {
            if let Err(errno) = self.unlink_entry(&path, AtFlags::empty()) {
                failures.push(ProviderCleanupFailure {
                    path: self.root.join(&path),
                    raw_code: errno.raw_os_error(),
                    message: format!("cannot unlink owned provider input: {errno}"),
                });
                remaining_files.push(path);
            }
        }
        remaining_files.reverse();
        self.created_files = remaining_files;

        let mut remaining_directories = Vec::new();
        for path in std::mem::take(&mut self.created_directories)
            .into_iter()
            .rev()
        {
            if let Err(errno) = self.unlink_entry(&path, AtFlags::REMOVEDIR) {
                failures.push(ProviderCleanupFailure {
                    path: self.root.join(&path),
                    raw_code: errno.raw_os_error(),
                    message: format!("cannot remove owned provider directory: {errno}"),
                });
                remaining_directories.push(path);
            }
        }
        remaining_directories.reverse();
        self.created_directories = remaining_directories;

        if self.created_files.is_empty() && self.created_directories.is_empty() {
            if let Err(errno) =
                rustix::fs::unlinkat(&self.parent_fd, &self.root_name, AtFlags::REMOVEDIR)
            {
                failures.push(ProviderCleanupFailure {
                    path: self.root.clone(),
                    raw_code: errno.raw_os_error(),
                    message: format!("cannot remove owned provider image directory: {errno}"),
                });
            } else {
                self.cleaned = true;
            }
        }
        failures
    }

    fn unlink_entry(&self, relative: &Path, flags: AtFlags) -> Result<(), rustix::io::Errno> {
        let name = relative.file_name().ok_or(rustix::io::Errno::INVAL)?;
        let parent = relative.parent().ok_or(rustix::io::Errno::INVAL)?;
        let parent_fd = descend(self.root_fd.as_fd(), parent)?;
        rustix::fs::unlinkat(parent_fd, name, flags)
    }

    pub(crate) fn preserve(&self) {
        self.preserved.store(true, Ordering::Relaxed);
    }

    fn write_file(&mut self, relative: &Path, bytes: &[u8]) -> Result<(), ProviderError> {
        super::validate_relative(relative)?;
        let path = self.path(relative);
        let (parent, name) = relative
            .parent()
            .zip(relative.file_name())
            .expect("validated relative path has a basename");
        let parent_fd = self.ensure_parent_directories(parent)?;
        let c_name = CString::new(name.as_encoded_bytes()).map_err(|_| {
            ProviderError::new(format!(
                "private provider path contains a NUL byte: {}",
                relative.display()
            ))
        })?;
        let fd = rustix::fs::openat(
            parent_fd,
            &c_name,
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::from_raw_mode(0o600),
        )
        .map_err(|errno| descriptor_error(&path, "create private provider input", errno))?;
        self.created_files.push(relative.to_owned());
        complete_provider_file(
            std::fs::File::from(fd),
            &path,
            |file| {
                file.write_all(bytes)
                    .map_err(|error| ProviderError::materialization_io(path.clone(), error))?;
                rustix::fs::fchmod(file.as_fd(), Mode::from_raw_mode(0o400)).map_err(|errno| {
                    descriptor_error(&path, "make provider input read-only", errno)
                })
            },
            close_provider_writer,
        )
    }

    /// Create missing prefixes and return their pinned directory for leaf creation.
    fn ensure_parent_directories(&mut self, parent: &Path) -> Result<DirRef<'_>, ProviderError> {
        let mut current = DirRef::Root(self.root_fd.as_fd());
        let mut prefix = PathBuf::new();
        for component in parent.components() {
            let Component::Normal(name) = component else {
                return Err(ProviderError::new(format!(
                    "private provider path is not a normalized relative path: {}",
                    parent.display()
                )));
            };
            prefix.push(name);
            if !self.created_directories.contains(&prefix) {
                let c_name = CString::new(name.as_encoded_bytes()).map_err(|_| {
                    ProviderError::new(format!(
                        "private provider path contains a NUL byte: {}",
                        prefix.display()
                    ))
                })?;
                rustix::fs::mkdirat(&current, &c_name, Mode::from_raw_mode(0o700)).map_err(
                    |errno| {
                        descriptor_error(
                            &self.root.join(&prefix),
                            "create private provider subdirectory",
                            errno,
                        )
                    },
                )?;
                self.created_directories.push(prefix.clone());
            }
            current = DirRef::Child(open_child_directory(&current, name).map_err(|errno| {
                descriptor_error(
                    &self.root.join(&prefix),
                    "open private provider subdirectory",
                    errno,
                )
            })?);
        }
        Ok(current)
    }
}

impl Drop for OwnedProviderFiles {
    fn drop(&mut self) {
        if !self.preserved.load(Ordering::Relaxed) {
            let failures = self.cleanup();
            if let Some(failure) = failures.first() {
                eprintln!(
                    "jai: {} (remaining owned provider image: {})",
                    failure.message,
                    failure.path.display()
                );
            }
        }
    }
}

#[path = "provider_files/candidate.rs"]
mod candidate;
#[path = "provider_files/capture.rs"]
mod capture;
#[path = "provider_files/read.rs"]
mod read;
#[cfg(test)]
#[path = "provider_files/tests.rs"]
#[allow(clippy::disallowed_methods, reason = "test fixture path assertions")]
mod tests;
use candidate::{close_provider_writer, complete_provider_file};
use read::{descriptor_error, list_directory, open_parent, read_regular_file, require_file_type};
