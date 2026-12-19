//! Enumerate from opened directory handles; never rediscover a renamed root by path.

use super::*;

pub(super) fn list_directory(
    cursor: &File,
    base: &Path,
    relative: &Path,
    output: &mut Vec<PathBuf>,
) -> Result<(), ProviderError> {
    // FILE_ID_EXTD_DIR_INFO records require 8-byte alignment. Initialize the
    // entire buffer, so parsing a malformed result still never reads uninitialized memory.
    #[repr(align(8))]
    struct Buffer([u8; 8192]);
    let mut buffer = Box::new(Buffer([0; 8192]));
    let path = base.join(relative);
    let malformed = || descriptor_error(&path, "decode provider directory entry", invalid_object());
    let mut class = FileIdExtdDirectoryRestartInfo;
    loop {
        // SAFETY: cursor is live and buffer is writable, aligned and in bounds.
        if unsafe {
            GetFileInformationByHandleEx(
                cursor.as_raw_handle(),
                class,
                buffer.0.as_mut_ptr().cast(),
                buffer.0.len() as u32,
            )
        } == 0
        {
            let error = io::Error::last_os_error();
            if error.raw_os_error() == Some(ERROR_NO_MORE_FILES as i32) {
                return Ok(());
            }
            return Err(descriptor_error(&path, "read provider directory", error));
        }
        class = FileIdExtdDirectoryInfo;
        let mut tail = &buffer.0[..];
        loop {
            fn number(record: &[u8], offset: usize) -> Option<usize> {
                Some(u32::from_ne_bytes(record.get(offset..offset + 4)?.try_into().ok()?) as usize)
            }
            let advance = number(tail, offset_of!(FILE_ID_EXTD_DIR_INFO, NextEntryOffset))
                .ok_or_else(malformed)?;
            let record = if advance == 0 {
                tail
            } else {
                tail.get(..advance).ok_or_else(malformed)?
            };
            let attributes = number(record, offset_of!(FILE_ID_EXTD_DIR_INFO, FileAttributes))
                .ok_or_else(malformed)? as u32;
            let name_len = number(record, offset_of!(FILE_ID_EXTD_DIR_INFO, FileNameLength))
                .ok_or_else(malformed)?;
            let start = offset_of!(FILE_ID_EXTD_DIR_INFO, FileName);
            let end = start.checked_add(name_len).ok_or_else(malformed)?;
            let name = record
                .get(start..end)
                .filter(|name| !name.is_empty() && name.len() % 2 == 0)
                .ok_or_else(malformed)?;
            let units: Vec<u16> = name
                .chunks_exact(2)
                .map(|pair| u16::from_ne_bytes([pair[0], pair[1]]))
                .collect();
            let name = OsString::from_wide(&units);
            if name != "." && name != ".." {
                // Reject a name which Windows Path would interpret as a prefix,
                // stream or multi-component path before it reaches Path::join.
                if units.iter().any(|&unit| matches!(unit, 0 | 47 | 58 | 92)) {
                    return Err(malformed());
                }
                let child = relative.join(&name);
                let absolute = base.join(&child);
                if attributes & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
                    return Err(descriptor_error(
                        &absolute,
                        "reject reparse point in provider tree",
                        invalid_object(),
                    ));
                }
                if attributes & FILE_ATTRIBUTE_DIRECTORY != 0 {
                    let opened = open_directory(cursor, &name).map_err(|error| {
                        descriptor_error(&absolute, "open provider subdirectory", error)
                    })?;
                    let id = object_id(&opened).map_err(|error| {
                        descriptor_error(&absolute, "identify provider subdirectory", error)
                    })?;
                    let id_start = offset_of!(FILE_ID_EXTD_DIR_INFO, FileId);
                    if id.1 != record[id_start..id_start + 16] {
                        return Err(ProviderError::new(format!(
                            "provider directory changed during inventory: {}",
                            absolute.display()
                        )));
                    }
                    list_directory(&opened, base, &child, output)?;
                } else {
                    output.push(child);
                }
            }
            if advance == 0 {
                break;
            }
            tail = &tail[advance..];
        }
    }
}
