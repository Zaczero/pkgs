//! Shared filesystem-aware I/O helpers matching workspace error discipline.

use std::io;

/// Convert `ErrorKind::NotFound` into `Ok(None)` while propagating every other
/// I/O error untouched.
///
/// Use with `std::fs::metadata`, `std::fs::symlink_metadata`, or `File::open`
/// instead of boolean `Path` predicates so permission, `ENOTDIR`, and I/O
/// failures are never silently mistaken for absence.
#[inline]
pub fn if_present<T>(result: io::Result<T>) -> io::Result<Option<T>> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// Live filesystem identity, including through hard links. Use metadata from
/// `File::metadata` or `fs::metadata`, not a directory entry (which may lack
/// the Windows volume serial number and file index). Not a persistent ID.
pub fn file_identity(metadata: &std::fs::Metadata) -> io::Result<(u64, u64)> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok((metadata.dev(), metadata.ino()))
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        metadata
            .volume_serial_number()
            .zip(metadata.file_index())
            .map(|(volume, index)| (u64::from(volume), index))
            .ok_or_else(|| io::Error::other("Windows file identity unavailable"))
    }
}

/// Decode a Jai path or argument for the compiler host (not the build target).
/// Unix preserves arbitrary native bytes. Windows uses UTF-8 extended with
/// isolated UTF-16 surrogates (WTF-8); reject malformed and noncanonical input
/// rather than naming a different file by substitution. No C string terminator.
pub fn try_path_from_bytes(bytes: &[u8]) -> io::Result<std::path::PathBuf> {
    if bytes.contains(&0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "NUL in host path or argument",
        ));
    }
    decode_path(bytes)
}

#[cfg(unix)]
pub(crate) fn decode_path(bytes: &[u8]) -> io::Result<std::path::PathBuf> {
    use std::os::unix::ffi::OsStrExt;
    Ok(std::ffi::OsStr::from_bytes(bytes).into())
}

#[cfg(windows)]
pub(crate) fn decode_path(bytes: &[u8]) -> io::Result<std::path::PathBuf> {
    use std::ffi::OsString;
    use std::os::windows::ffi::OsStringExt;

    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid WTF-8 in Windows path or argument",
        )
    };
    let mut remaining = bytes;
    let mut wide = Vec::new();
    loop {
        match std::str::from_utf8(remaining) {
            Ok(text) if wide.is_empty() => return Ok(text.into()),
            Ok(text) => {
                wide.extend(text.encode_utf16());
                break;
            },
            Err(error) => {
                let (prefix, rest) = remaining.split_at(error.valid_up_to());
                let [0xED, high @ 0xA0..=0xBF, low @ 0x80..=0xBF, tail @ ..] = rest else {
                    return Err(invalid());
                };
                wide.extend(
                    std::str::from_utf8(prefix)
                        .expect("valid UTF-8 prefix")
                        .encode_utf16(),
                );
                wide.push(0xD000 | (u16::from(*high & 63) << 6) | u16::from(*low & 63));
                remaining = tail;
            },
        }
    }
    let value = OsString::from_wide(&wide);
    // Two separately encoded but adjacent halves of a pair would be collapsed
    // to one scalar, so they cannot have come from this host's byte view.
    if value.as_encoded_bytes() != bytes {
        return Err(invalid());
    }
    Ok(value.into())
}

/// Human-readable path bytes, even for malformed guest-supplied locations.
pub fn display_path_bytes(bytes: &[u8]) -> String {
    display_bytes(bytes, true)
}

pub(crate) fn display_bytes(bytes: &[u8], escape_controls: bool) -> String {
    use std::fmt::Write;
    let mut output = String::with_capacity(bytes.len());
    for chunk in bytes.utf8_chunks() {
        if escape_controls {
            output.push_str(&crate::escape_terminal_controls(chunk.valid()));
        } else {
            output.push_str(chunk.valid());
        }
        for byte in chunk.invalid() {
            write!(output, "\\x{byte:02X}").unwrap();
        }
    }
    output
}

/// Name a host file for consumers that interpret ordinary Win32 paths.
/// Clang appends `/`-separated header names and LLVM CodeView folds doubled
/// backslashes. Neither preserves verbatim syntax. Never change the spelling
/// used for identity or filesystem custody, or silently name another file.
#[cfg(windows)]
pub fn win32_tool_path(
    path: &std::path::Path,
) -> io::Result<std::borrow::Cow<'_, std::path::Path>> {
    use std::borrow::Cow;
    use std::path::{Component, Path, PathBuf, Prefix};

    let invalid = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "path requires a Windows namespace or encoding not supported by LLVM",
        )
    };
    let text = path.to_str().ok_or_else(invalid)?;
    let Some(Component::Prefix(prefix)) = path.components().next() else {
        return Err(invalid());
    };
    if !path.is_absolute() {
        return Err(invalid());
    }
    let unc = |suffix: &str| Cow::Owned(PathBuf::from(format!("//{}", suffix.replace('\\', "/"))));
    match prefix.kind() {
        Prefix::Disk(_) => Ok(Cow::Borrowed(path)),
        Prefix::UNC(..) => Ok(unc(&text[2..])),
        Prefix::VerbatimDisk(_)
            if text
                .get(7..)
                .is_some_and(|tail| tail.split_terminator('\\').all(ordinary_component)) =>
        {
            Ok(Cow::Borrowed(Path::new(&text[4..])))
        },
        Prefix::VerbatimUNC(..) => {
            let share = text.get(8..).ok_or_else(invalid)?;
            if !share.split_terminator('\\').all(ordinary_component) {
                return Err(invalid());
            }
            Ok(unc(share))
        },
        _ => Err(invalid()),
    }
}

#[cfg(windows)]
fn ordinary_component(name: &str) -> bool {
    if name.is_empty()
        || name.ends_with(['.', ' '])
        || name.contains(['/', ':', '?', '*', '<', '>', '|', '"'])
    {
        return false;
    }
    // DOS devices are also reserved with extensions and superscript digits.
    let stem = name
        .split_once('.')
        .map_or(name, |(stem, _)| stem)
        .trim_end_matches(' ');
    if ["AUX", "CON", "CONIN$", "CONOUT$", "NUL", "PRN"]
        .iter()
        .any(|d| stem.eq_ignore_ascii_case(d))
    {
        return false;
    }
    !stem.split_at_checked(3).is_some_and(|(prefix, digit)| {
        (prefix.eq_ignore_ascii_case("COM") || prefix.eq_ignore_ascii_case("LPT"))
            && (matches!(digit, "¹" | "²" | "³") || matches!(digit.as_bytes(), [b'0'..=b'9']))
    })
}

#[cfg(test)]
mod tests {
    use std::io::{self, ErrorKind};

    use super::if_present;

    #[test]
    #[cfg(windows)]
    fn win32_tool_paths_preserve_the_drive_or_share_and_reject_aliases() {
        use std::path::Path;

        use super::win32_tool_path;
        for (raw, expected) in [
            (r"\\?\C:\", r"C:\"),
            (r"\\?\C:\User Name\🌏\app.jai", r"C:\User Name\🌏\app.jai"),
            (r"\\?\C:\Includes\", r"C:\Includes\"),
            (r"\\?\UNC\server\share\", "//server/share/"),
            (
                r"\\?\UNC\server\share\src\lib.jai",
                "//server/share/src/lib.jai",
            ),
            (r"\\server\share\lib.jai", "//server/share/lib.jai"),
        ] {
            assert_eq!(
                win32_tool_path(Path::new(raw)).unwrap().to_str(),
                Some(expected)
            );
        }
        for raw in [
            r"\\?\C:\file.",
            r"\\?\C:\space ",
            r"\\?\C:\trick\..\x",
            r"\\?\C:\trick\\x",
            r"\\?\C:\trick\..\",
            r"\\?\C:\dir/a",
            r"\\?\C:\nul.txt",
            r"\\?\C:\lPt¹.abc",
            r"\\?\C:\aux .jai",
            r"\\?\UNC\server\share\a.\x",
            r"\\?\Volume{0}\a",
            r"\\.\PIPE\app",
            "C:sub",
        ] {
            assert!(win32_tool_path(Path::new(raw)).is_err(), "{raw}");
        }
    }

    #[test]
    fn classifies_present_absent_and_error_distinctly() {
        assert_eq!(if_present(Ok(7u32)).unwrap(), Some(7));
        assert_eq!(
            if_present::<u32>(Err(io::Error::new(ErrorKind::NotFound, "missing"))).unwrap(),
            None
        );
        let error = if_present::<u32>(Err(io::Error::new(ErrorKind::PermissionDenied, "denied")))
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::PermissionDenied);
    }
}
