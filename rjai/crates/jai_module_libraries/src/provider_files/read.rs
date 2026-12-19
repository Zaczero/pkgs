use std::os::unix::ffi::OsStrExt;

use super::*;

pub(super) fn open_parent<'a>(
    root_path: &Path,
    root_fd: BorrowedFd<'a>,
    relative: &Path,
) -> Result<(DirRef<'a>, CString), ProviderError> {
    let (parent, name) = relative
        .parent()
        .zip(relative.file_name())
        .expect("validated relative path has a basename");
    let directory = descend(root_fd, parent).map_err(|errno| {
        descriptor_error(
            &root_path.join(relative),
            "open source path component",
            errno,
        )
    })?;
    let name = CString::new(name.as_encoded_bytes()).map_err(|_| {
        ProviderError::new(format!(
            "provider source path contains a NUL byte: {}",
            relative.display()
        ))
    })?;
    Ok((directory, name))
}

pub(super) fn read_regular_file(
    root_path: &Path,
    root_fd: BorrowedFd<'_>,
    relative: &Path,
) -> Result<Vec<u8>, ProviderError> {
    super::super::validate_relative(relative)?;
    let (parent, name) = open_parent(root_path, root_fd, relative)?;
    let path = root_path.join(relative);
    let fd = rustix::fs::openat(
        parent,
        &name,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK,
        Mode::empty(),
    )
    .map_err(|errno| descriptor_error(&path, "open source file", errno))?;
    require_file_type(&fd, FileType::RegularFile, &path, "source file")?;
    read_fd(fd, &path)
}

pub(super) fn list_directory(
    fd: impl AsFd,
    relative: &Path,
    output: &mut Vec<PathBuf>,
) -> Result<(), ProviderError> {
    let mut directory = Dir::read_from(&fd)
        .map_err(|errno| descriptor_error(relative, "read provider directory", errno))?;
    while let Some(entry) = directory.read() {
        let entry = entry
            .map_err(|errno| descriptor_error(relative, "read provider directory entry", errno))?;
        let name = entry.file_name().to_bytes();
        if name == b"." || name == b".." {
            continue;
        }
        let child = relative.join(std::ffi::OsStr::from_bytes(name));
        match entry.file_type() {
            FileType::Directory => {
                let child_fd = open_child_directory(&fd, entry.file_name()).map_err(|errno| {
                    descriptor_error(&child, "open provider subdirectory", errno)
                })?;
                let stat = rustix::fs::fstat(&child_fd).map_err(|errno| {
                    descriptor_error(&child, "inspect provider subdirectory", errno)
                })?;
                if stat.st_ino != entry.ino()
                    || FileType::from_raw_mode(stat.st_mode) != FileType::Directory
                {
                    return Err(ProviderError::new(format!(
                        "provider directory changed during inventory: {}",
                        child.display()
                    )));
                }
                list_directory(&child_fd, &child, output)?;
            },
            FileType::RegularFile => output.push(child),
            _ => {
                return Err(ProviderError::new(format!(
                    "provider tree contains a non-regular entry: {}",
                    child.display()
                )));
            },
        }
    }
    Ok(())
}

pub(super) fn require_file_type(
    fd: &OwnedFd,
    expected: FileType,
    path: &Path,
    description: &str,
) -> Result<(), ProviderError> {
    let stat = rustix::fs::fstat(fd)
        .map_err(|errno| descriptor_error(path, "inspect provider input", errno))?;
    if FileType::from_raw_mode(stat.st_mode) != expected {
        return Err(ProviderError::new(format!(
            "{description} is not the required regular filesystem object: {}",
            path.display()
        )));
    }
    Ok(())
}

fn read_fd(fd: OwnedFd, path: &Path) -> Result<Vec<u8>, ProviderError> {
    let mut file = std::fs::File::from(fd);
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)
        .map_err(|error| ProviderError::input_io(path.to_owned(), error))?;
    Ok(bytes)
}

pub(super) fn descriptor_error(
    path: &Path,
    operation: &'static str,
    errno: rustix::io::Errno,
) -> ProviderError {
    ProviderError {
        context: crate::ProviderErrorContext {
            origin: Some(path.to_owned()),
            ..crate::ProviderErrorContext::default()
        },
        cause: Box::new(crate::ProviderFailure::DescriptorIo {
            path: path.to_owned(),
            operation,
            raw_code: errno.raw_os_error(),
            message: errno.to_string(),
        }),
        cleanup: Vec::new(),
    }
}
