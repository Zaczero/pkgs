//! Handle-relative provider custody on Windows. The only path-based open is the
//! volume/share root; each subsequent component is opened without reparse traversal.

use std::collections::BTreeMap;
use std::ffi::{OsStr, OsString};
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::mem::{offset_of, size_of};
use std::os::windows::ffi::{OsStrExt, OsStringExt};
use std::os::windows::fs::OpenOptionsExt;
use std::os::windows::io::{AsRawHandle, FromRawHandle, IntoRawHandle};
use std::path::{Component, Path, PathBuf};
use std::ptr::{null, null_mut};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use windows_sys::Wdk::Foundation::OBJECT_ATTRIBUTES;
use windows_sys::Wdk::Storage::FileSystem::{
    FILE_CREATE, FILE_DIRECTORY_FILE, FILE_NON_DIRECTORY_FILE, FILE_OPEN, FILE_OPEN_REPARSE_POINT,
    FILE_SYNCHRONOUS_IO_NONALERT, NtCreateFile,
};
use windows_sys::Win32::Foundation::{
    CloseHandle, ERROR_ALREADY_EXISTS, ERROR_FILE_EXISTS, ERROR_FILE_INVALID, ERROR_INVALID_DATA,
    ERROR_NO_MORE_FILES, LocalFree, OBJ_CASE_INSENSITIVE, OBJ_DONT_REPARSE, RtlNtStatusToDosError,
    UNICODE_STRING,
};
use windows_sys::Win32::Security::Authorization::{
    ConvertStringSecurityDescriptorToSecurityDescriptorW, SDDL_REVISION_1,
};
use windows_sys::Win32::Security::PSECURITY_DESCRIPTOR;
use windows_sys::Win32::Storage::FileSystem::*;
use windows_sys::Win32::System::IO::IO_STATUS_BLOCK;
use windows_sys::Win32::System::SystemServices::FILE_PERSISTENT_ACLS;

use crate::{FileIdentity, ProviderCleanupFailure, ProviderError};

#[path = "capture.rs"]
mod capture;

const SHARE: u32 = FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE;
const SOURCE_DIRECTORY: u32 = FILE_LIST_DIRECTORY | FILE_TRAVERSE | FILE_READ_ATTRIBUTES;
const OWNED_DIRECTORY: u32 = SOURCE_DIRECTORY | FILE_ADD_FILE | FILE_ADD_SUBDIRECTORY | DELETE;

fn descriptor_error(path: &Path, operation: &'static str, source: io::Error) -> ProviderError {
    if source.raw_os_error().is_none() {
        return ProviderError::input_io(path, source);
    }
    ProviderError {
        context: crate::ProviderErrorContext {
            origin: Some(path.to_owned()),
            ..crate::ProviderErrorContext::default()
        },
        cause: Box::new(crate::ProviderFailure::DescriptorIo {
            path: path.to_owned(),
            operation,
            raw_code: source
                .raw_os_error()
                .expect("descriptor operation reports Win32 errors"),
            message: source.to_string(),
        }),
        cleanup: Vec::new(),
    }
}

fn invalid_object() -> io::Error {
    io::Error::from_raw_os_error(ERROR_INVALID_DATA as i32)
}

struct PrivateAcl(PSECURITY_DESCRIPTOR);

impl PrivateAcl {
    fn new() -> io::Result<Self> {
        // A protected DACL gives only the owner and SYSTEM access. Inheritance
        // applies inside the image, never from the user-selected scratch parent.
        let mut descriptor = null_mut();
        // SAFETY: the string is NUL-terminated; descriptor is a valid out parameter.
        if unsafe {
            ConvertStringSecurityDescriptorToSecurityDescriptorW(
                windows_sys::w!("D:P(A;OICI;FA;;;OW)(A;OICI;FA;;;SY)"),
                SDDL_REVISION_1,
                &mut descriptor,
                null_mut(),
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(Self(descriptor))
    }
}

impl Drop for PrivateAcl {
    fn drop(&mut self) {
        // SAFETY: the conversion API transferred a LocalFree allocation to us.
        unsafe { LocalFree(self.0) };
    }
}

#[derive(Clone, Copy)]
enum Kind {
    File,
    Directory,
}

/// # Safety
/// `T` must be the C output struct specified by `class`, with all returned bit patterns valid.
unsafe fn file_info<T: Default>(file: &File, class: FILE_INFO_BY_HANDLE_CLASS) -> io::Result<T> {
    let mut info = T::default();
    // SAFETY: the caller supplies the corresponding C struct for class,
    // and the live file handle and output buffer last through the call.
    if unsafe {
        GetFileInformationByHandleEx(
            file.as_raw_handle(),
            class,
            (&raw mut info).cast(),
            size_of::<T>() as u32,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(info)
}

fn require_kind(file: &File, kind: Kind) -> io::Result<()> {
    // SAFETY: file owns the live handle.
    match unsafe {
        windows_sys::Win32::Foundation::SetLastError(0);
        GetFileType(file.as_raw_handle())
    } {
        FILE_TYPE_DISK => {},
        FILE_TYPE_UNKNOWN => {
            let error = io::Error::last_os_error();
            return Err(if error.raw_os_error() == Some(0) {
                invalid_object()
            } else {
                error
            });
        },
        _ => return Err(invalid_object()),
    }
    // SAFETY: FileAttributeTagInfo writes FILE_ATTRIBUTE_TAG_INFO.
    let info: FILE_ATTRIBUTE_TAG_INFO = unsafe { file_info(file, FileAttributeTagInfo) }?;
    if info.FileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0
        || (info.FileAttributes & FILE_ATTRIBUTE_DIRECTORY != 0) != matches!(kind, Kind::Directory)
    {
        return Err(invalid_object());
    }
    Ok(())
}

/// One native component, never a stream, DOS device path, or relative traversal.
fn open_at(
    parent: &File,
    name: &OsStr,
    kind: Kind,
    access: u32,
    create: bool,
    acl: Option<&PrivateAcl>,
) -> io::Result<File> {
    let mut units: Vec<u16> = name.encode_wide().collect();
    if units.is_empty()
        || units == [u16::from(b'.')]
        || units == [u16::from(b'.'); 2]
        || units.iter().any(|&unit| matches!(unit, 0 | 47 | 58 | 92))
    {
        return Err(invalid_object());
    }
    let length = u16::try_from(units.len().saturating_mul(2)).map_err(|_| invalid_object())?;
    let name = UNICODE_STRING {
        Length: length,
        MaximumLength: length,
        Buffer: units.as_mut_ptr(),
    };
    let attributes = OBJECT_ATTRIBUTES {
        Length: size_of::<OBJECT_ATTRIBUTES>() as u32,
        RootDirectory: parent.as_raw_handle(),
        ObjectName: &name,
        Attributes: OBJ_CASE_INSENSITIVE | OBJ_DONT_REPARSE,
        SecurityDescriptor: acl.map_or(null(), |acl| acl.0.cast_const().cast()),
        SecurityQualityOfService: null(),
    };
    let options = FILE_SYNCHRONOUS_IO_NONALERT
        | FILE_OPEN_REPARSE_POINT
        | if create {
            match kind {
                Kind::Directory => FILE_DIRECTORY_FILE,
                Kind::File => FILE_NON_DIRECTORY_FILE,
            }
        } else {
            // Inspect the opened object itself rather than inferring its type by name.
            0
        };
    let mut status_block = IO_STATUS_BLOCK::default();
    let mut handle = null_mut();
    // SAFETY: all input and output buffers live through this synchronous call;
    // the object name is counted in bytes and the parent is a live directory.
    let status = unsafe {
        NtCreateFile(
            &mut handle,
            access | SYNCHRONIZE,
            &attributes,
            &mut status_block,
            null(),
            FILE_ATTRIBUTE_NORMAL,
            SHARE,
            if create { FILE_CREATE } else { FILE_OPEN },
            options,
            null(),
            0,
        )
    };
    if status < 0 {
        // SAFETY: this conversion takes any NTSTATUS value.
        let code = unsafe { RtlNtStatusToDosError(status) };
        return Err(io::Error::from_raw_os_error(code as i32));
    }
    // SAFETY: successful exclusive creation/open transfers one handle. It is not inheritable.
    let file = unsafe { File::from_raw_handle(handle) };
    if !create {
        require_kind(&file, kind)?;
    }
    Ok(file)
}

fn open_directory(parent: &File, name: &OsStr) -> io::Result<File> {
    open_at(parent, name, Kind::Directory, SOURCE_DIRECTORY, false, None)
}

/// Resolve intermediate components from their checked handles, not the original path.
fn descend<'a>(root: &'a File, path: &Path) -> io::Result<DirRef<'a>> {
    let mut directory = DirRef::Root(root);
    for component in path.components() {
        let Component::Normal(name) = component else {
            return Err(invalid_object());
        };
        directory = DirRef::Child(open_directory(directory.file(), name)?);
    }
    Ok(directory)
}

enum DirRef<'a> {
    Root(&'a File),
    Child(File),
}

impl DirRef<'_> {
    fn file(&self) -> &File {
        match self {
            Self::Root(file) => file,
            Self::Child(file) => file,
        }
    }
}

fn open_relative(root: &File, relative: &Path, kind: Kind, access: u32) -> io::Result<File> {
    let (parent, name) = relative
        .parent()
        .zip(relative.file_name())
        .ok_or_else(invalid_object)?;
    open_at(
        descend(root, parent)?.file(),
        name,
        kind,
        access,
        false,
        None,
    )
}

pub(crate) struct SourceDirectory {
    path: PathBuf,
    directory: File,
    inventory_cursor: Mutex<()>,
}

impl SourceDirectory {
    pub(crate) fn open(path: &Path) -> Result<Self, ProviderError> {
        Self::open_with_access(path, SOURCE_DIRECTORY)
    }

    fn open_with_access(path: &Path, access: u32) -> Result<Self, ProviderError> {
        let absolute = if path.is_absolute() {
            path.to_owned()
        } else {
            std::env::current_dir()
                .map_err(|error| ProviderError::input_io(path, error))?
                .join(path)
        };
        let mut parts = absolute.components();
        let Some(Component::Prefix(prefix)) = parts.next() else {
            return Err(ProviderError::input_io(path, invalid_object()));
        };
        // Never bootstrap from the Win32 device namespace (e.g. \\.\PIPE).
        if !matches!(
            prefix.kind(),
            std::path::Prefix::Disk(_)
                | std::path::Prefix::VerbatimDisk(_)
                | std::path::Prefix::UNC(_, _)
                | std::path::Prefix::VerbatimUNC(_, _)
        ) || parts.next() != Some(Component::RootDir)
        {
            return Err(ProviderError::input_io(path, invalid_object()));
        }
        // Identify the final directory for access selection, but still open and
        // check every component before a parent component returns to its handle.
        let mut effective = Vec::new();
        for (index, component) in parts.clone().enumerate() {
            match component {
                Component::Normal(_) => effective.push(index),
                Component::ParentDir => {
                    effective.pop();
                },
                Component::CurDir => {},
                _ => return Err(ProviderError::input_io(path, invalid_object())),
            }
        }
        let selected = effective.last().copied();
        let mut volume = prefix.as_os_str().to_os_string();
        volume.push(r"\");
        let mut normalized = PathBuf::from(volume);
        let root = OpenOptions::new()
            .access_mode(if selected.is_none() {
                access
            } else {
                SOURCE_DIRECTORY
            })
            .share_mode(SHARE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT)
            .open(&normalized)
            .and_then(|directory| {
                require_kind(&directory, Kind::Directory)?;
                Ok(directory)
            })
            .map_err(|error| descriptor_error(&normalized, "open source directory", error))?;
        let mut directories = vec![root];
        for (index, component) in parts.enumerate() {
            match component {
                Component::CurDir => {},
                Component::ParentDir if directories.len() > 1 => {
                    directories.pop();
                    normalized.pop();
                },
                Component::ParentDir => {},
                Component::Normal(name) => {
                    normalized.push(name);
                    let parent = directories.last().expect("root retained");
                    let directory = open_at(
                        parent,
                        name,
                        Kind::Directory,
                        if selected == Some(index) {
                            access
                        } else {
                            SOURCE_DIRECTORY
                        },
                        false,
                        None,
                    )
                    .map_err(|error| {
                        descriptor_error(&normalized, "open source directory", error)
                    })?;
                    directories.push(directory);
                },
                _ => unreachable!("components validated above"),
            }
        }
        Ok(Self {
            path: normalized,
            directory: directories.pop().expect("root retained"),
            inventory_cursor: Mutex::new(()),
        })
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn read_regular_file(&self, relative: &Path) -> Result<Vec<u8>, ProviderError> {
        read_regular_file(&self.directory, &self.path, relative)
    }

    pub(crate) fn list_regular_files(
        &self,
        relative: &Path,
    ) -> Result<Vec<PathBuf>, ProviderError> {
        if !relative.as_os_str().is_empty() {
            super::validate_relative(relative)?;
        }
        let path = self.path.join(relative);
        let directory = descend(&self.directory, relative)
            .map_err(|error| descriptor_error(&path, "open source directory component", error))?;
        let mut paths = Vec::new();
        let _cursor = self
            .inventory_cursor
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        enumerate::list_directory(directory.file(), &path, Path::new(""), &mut paths)?;
        paths.sort();
        Ok(paths)
    }
}

fn read_regular_file(root: &File, base: &Path, relative: &Path) -> Result<Vec<u8>, ProviderError> {
    super::validate_relative(relative)?;
    let path = base.join(relative);
    let mut file = open_relative(root, relative, Kind::File, FILE_GENERIC_READ)
        .map_err(|error| descriptor_error(&path, "open source file", error))?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .map_err(|error| ProviderError::input_io(path, error))?;
    Ok(bytes)
}

#[derive(Eq, PartialEq)]
struct ObjectId(u64, [u8; 16]);

fn object_id(file: &File) -> io::Result<ObjectId> {
    // SAFETY: FileIdInfo writes FILE_ID_INFO.
    let info: FILE_ID_INFO = unsafe { file_info(file, FileIdInfo) }?;
    Ok(ObjectId(info.VolumeSerialNumber, info.FileId.Identifier))
}

fn set_readonly(file: &File) -> io::Result<()> {
    let info = FILE_BASIC_INFO {
        FileAttributes: FILE_ATTRIBUTE_READONLY,
        ..Default::default()
    };
    // SAFETY: file owns the live handle and info is the matching input structure.
    if unsafe {
        SetFileInformationByHandle(
            file.as_raw_handle(),
            FileBasicInfo,
            (&raw const info).cast(),
            size_of::<FILE_BASIC_INFO>() as u32,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn delete(file: &File) -> io::Result<()> {
    let info = FILE_DISPOSITION_INFO_EX {
        Flags: FILE_DISPOSITION_FLAG_DELETE
            | FILE_DISPOSITION_FLAG_POSIX_SEMANTICS
            | FILE_DISPOSITION_FLAG_IGNORE_READONLY_ATTRIBUTE,
    };
    // SAFETY: file owns the live handle and info is the matching input structure.
    if unsafe {
        SetFileInformationByHandle(
            file.as_raw_handle(),
            FileDispositionInfoEx,
            (&raw const info).cast(),
            size_of::<FILE_DISPOSITION_INFO_EX>() as u32,
        )
    } == 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn close(file: File) -> io::Result<()> {
    // SAFETY: the consumed file transfers the live handle exactly once.
    if unsafe { CloseHandle(file.into_raw_handle()) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn cleanup_failure(path: PathBuf, operation: &str, source: io::Error) -> ProviderCleanupFailure {
    ProviderCleanupFailure {
        path,
        raw_code: source.raw_os_error().expect("cleanup reports Win32 errors"),
        message: format!("{operation}: {source}"),
    }
}

pub(crate) struct OwnedProviderFiles {
    root: PathBuf,
    directory: Option<File>,
    created_files: Vec<(PathBuf, ObjectId)>,
    created_directories: Vec<(PathBuf, ObjectId)>,
    file_ids: BTreeMap<PathBuf, [u8; 32]>,
    preserved: AtomicBool,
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
        let parent =
            SourceDirectory::open_with_access(parent, SOURCE_DIRECTORY | FILE_ADD_SUBDIRECTORY)?;
        let mut flags = 0;
        // SAFETY: parent is an open directory, flags is writable, and both
        // optional string buffers are omitted with zero lengths.
        if unsafe {
            GetVolumeInformationByHandleW(
                parent.directory.as_raw_handle(),
                null_mut(),
                0,
                null_mut(),
                null_mut(),
                &mut flags,
                null_mut(),
                0,
            )
        } == 0
        {
            return Err(descriptor_error(
                parent.path(),
                "query provider volume permissions",
                io::Error::last_os_error(),
            ));
        }
        if flags & FILE_PERSISTENT_ACLS == 0 {
            return Err(ProviderError::new(format!(
                "private provider image requires a filesystem with persistent ACLs: {}",
                parent.path().display()
            )));
        }
        let acl = PrivateAcl::new().map_err(|error| {
            descriptor_error(parent.path(), "prepare private provider permissions", error)
        })?;
        static NEXT: AtomicU64 = AtomicU64::new(0);
        loop {
            let name = format!(
                ".jai-provider-inputs-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            );
            let root = parent.path.join(&name);
            let directory = match open_at(
                &parent.directory,
                OsStr::new(&name),
                Kind::Directory,
                OWNED_DIRECTORY,
                true,
                Some(&acl),
            ) {
                Ok(directory) => directory,
                Err(error) if matches!(error.raw_os_error(), Some(code) if code == ERROR_FILE_EXISTS as i32 || code == ERROR_ALREADY_EXISTS as i32) =>
                {
                    continue;
                },
                Err(error) => {
                    return Err(descriptor_error(
                        &root,
                        "create private provider image",
                        error,
                    ));
                },
            };
            return Ok(Self {
                root,
                directory: Some(directory),
                created_files: Vec::new(),
                created_directories: Vec::new(),
                file_ids: BTreeMap::new(),
                preserved: AtomicBool::new(false),
            });
        }
    }

    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    pub(crate) fn path(&self, relative: &Path) -> PathBuf {
        self.root.join(relative)
    }

    fn directory(&self) -> &File {
        self.directory
            .as_ref()
            .expect("owned provider directory is live")
    }

    pub(crate) fn read_regular_file(&self, relative: &Path) -> Result<Vec<u8>, ProviderError> {
        read_regular_file(self.directory(), &self.root, relative)
    }

    pub(crate) fn require_regular_file(&self, relative: &Path) -> Result<PathBuf, ProviderError> {
        super::validate_relative(relative)?;
        let path = self.path(relative);
        open_relative(self.directory(), relative, Kind::File, FILE_READ_ATTRIBUTES)
            .map_err(|error| descriptor_error(&path, "open owned provider image file", error))?;
        Ok(path)
    }

    fn write_file(&mut self, relative: &Path, bytes: &[u8]) -> Result<(), ProviderError> {
        let path = self.path(relative);
        let (parent, name) = relative
            .parent()
            .zip(relative.file_name())
            .expect("validated relative path");
        let parent = self.ensure_parent_directories(parent)?;
        let mut file = open_at(
            parent.file(),
            name,
            Kind::File,
            FILE_GENERIC_WRITE | FILE_READ_ATTRIBUTES | DELETE,
            true,
            None,
        )
        .map_err(|error| descriptor_error(&path, "create private provider input", error))?;
        drop(parent);
        let id = record_or_discard(&file, &path)?;
        self.created_files.push((relative.to_owned(), id));
        let write = file
            .write_all(bytes)
            .map_err(|error| ProviderError::materialization_io(&path, error))
            .and_then(|()| {
                set_readonly(&file).map_err(|error| {
                    descriptor_error(&path, "make provider input read-only", error)
                })
            });
        let close = close(file);
        match (write, close) {
            (Ok(()), Ok(())) => Ok(()),
            (Err(error), Ok(())) => Err(error),
            (Ok(()), Err(error)) => Err(ProviderError::materialization_io(path, error)),
            (Err(mut error), Err(close_error)) => {
                error.cleanup.push(cleanup_failure(
                    path,
                    "cannot close private provider writer",
                    close_error,
                ));
                Err(error)
            },
        }
    }

    fn ensure_parent_directories(&mut self, path: &Path) -> Result<DirRef<'_>, ProviderError> {
        let root = self
            .directory
            .as_ref()
            .expect("owned provider directory is live");
        let mut directory = DirRef::Root(root);
        let mut relative = PathBuf::new();
        for component in path.components() {
            let name = component.as_os_str();
            relative.push(name);
            let absolute = self.root.join(&relative);
            let owned = self
                .created_directories
                .iter()
                .find(|(path, _)| path == &relative);
            let child = open_at(
                directory.file(),
                name,
                Kind::Directory,
                OWNED_DIRECTORY,
                owned.is_none(),
                None,
            )
            .map_err(|error| {
                descriptor_error(
                    &absolute,
                    "open or create private provider subdirectory",
                    error,
                )
            })?;
            if let Some((_, id)) = owned {
                require_identity(&child, id).map_err(|error| {
                    descriptor_error(
                        &absolute,
                        "verify private provider directory identity",
                        error,
                    )
                })?;
            } else {
                let id = record_or_discard(&child, &absolute)?;
                self.created_directories.push((relative.clone(), id));
            }
            directory = DirRef::Child(child);
        }
        Ok(directory)
    }

    pub(crate) fn preserve(&self) {
        self.preserved.store(true, Ordering::Relaxed);
    }

    pub(crate) fn cleanup(&mut self) -> Vec<ProviderCleanupFailure> {
        let Some(root) = self
            .directory
            .as_ref()
            .filter(|_| !self.preserved.load(Ordering::Relaxed))
        else {
            return Vec::new();
        };
        let mut failures = Vec::new();
        cleanup_entries(
            root,
            &self.root,
            &mut self.created_files,
            Kind::File,
            &mut failures,
        );
        cleanup_entries(
            root,
            &self.root,
            &mut self.created_directories,
            Kind::Directory,
            &mut failures,
        );
        if self.created_files.is_empty() && self.created_directories.is_empty() {
            if let Err(error) = delete(root) {
                failures.push(cleanup_failure(
                    self.root.clone(),
                    "cannot remove owned provider image directory",
                    error,
                ));
            } else if let Err(error) = close(self.directory.take().expect("just borrowed root")) {
                failures.push(cleanup_failure(
                    self.root.clone(),
                    "cannot close owned provider image directory",
                    error,
                ));
            }
        }
        failures
    }
}

fn record_or_discard(file: &File, path: &Path) -> Result<ObjectId, ProviderError> {
    object_id(file).map_err(|error| {
        let mut error = descriptor_error(path, "identify newly created provider object", error);
        if let Err(cleanup) = delete(file) {
            error.cleanup.push(cleanup_failure(
                path.to_owned(),
                "cannot discard unidentified provider object",
                cleanup,
            ));
        }
        error
    })
}

fn require_identity(file: &File, id: &ObjectId) -> io::Result<()> {
    if &object_id(file)? != id {
        return Err(io::Error::from_raw_os_error(ERROR_FILE_INVALID as i32));
    }
    Ok(())
}

fn cleanup_entries(
    root: &File,
    base: &Path,
    entries: &mut Vec<(PathBuf, ObjectId)>,
    kind: Kind,
    failures: &mut Vec<ProviderCleanupFailure>,
) {
    let mut retained = Vec::new();
    for (relative, id) in std::mem::take(entries).into_iter().rev() {
        let result =
            open_relative(root, &relative, kind, DELETE | FILE_READ_ATTRIBUTES).and_then(|file| {
                require_identity(&file, &id)?;
                delete(&file)?;
                close(file)
            });
        if let Err(error) = result {
            let operation = match kind {
                Kind::File => "cannot unlink owned provider input",
                Kind::Directory => "cannot remove owned provider directory",
            };
            failures.push(cleanup_failure(base.join(&relative), operation, error));
            retained.push((relative, id));
        }
    }
    retained.reverse();
    *entries = retained;
}

impl Drop for OwnedProviderFiles {
    fn drop(&mut self) {
        if let Some(failure) = self.cleanup().first() {
            eprintln!(
                "jai: {} (remaining owned provider image: {})",
                failure.message,
                failure.path.display()
            );
        }
    }
}

#[path = "windows_inventory.rs"]
mod enumerate;

#[cfg(test)]
#[path = "windows_tests.rs"]
#[allow(clippy::disallowed_methods, reason = "test fixture path assertions")]
mod tests;
