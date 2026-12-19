use super::*;

pub(super) fn normalize_path(path: &Path) -> String {
    normalize_path_string(&path_to_string(path))
}

pub(super) fn normalize_path_string(path: &str) -> String {
    let path = Path::new(path);
    let mut root = String::new();
    let mut components = Vec::<&str>::new();
    for component in path.components() {
        match component {
            Component::Prefix(prefix) => {
                // A verbatim path uses backslashes exclusively; rewriting it
                // to slash form would change the path seen by the filesystem.
                if prefix.kind().is_verbatim() {
                    return path.to_str().expect("UTF-8 path key").to_owned();
                }
                root = match prefix.kind() {
                    std::path::Prefix::Disk(letter) => format!("{}:", char::from(letter)),
                    _ => prefix
                        .as_os_str()
                        .to_str()
                        .expect("UTF-8 prefix")
                        .replace('\\', "/"),
                };
            },
            Component::RootDir => root.push('/'),
            Component::CurDir => {},
            Component::ParentDir => {
                if components
                    .last()
                    .is_some_and(|component| *component != "..")
                {
                    components.pop();
                } else if !path.has_root() {
                    components.push("..");
                }
            },
            Component::Normal(part) => components.push(part.to_str().expect("UTF-8 path key")),
        }
    }
    if root.is_empty() && components.is_empty() {
        return ".".into();
    }
    root.push_str(&components.join("/"));
    root
}

/// Encode a host path as a stable UTF-8 key without losing Unix filename
/// bytes or isolated Windows surrogates. Escape the marker itself too.
pub fn path_to_string(path: &Path) -> String {
    use std::fmt::Write;
    let bytes = path.as_os_str().as_encoded_bytes();
    let mut output = String::with_capacity(bytes.len());
    for chunk in bytes.utf8_chunks() {
        for character in chunk.valid().chars() {
            output.push(character);
            if character == PATH_ESCAPE {
                output.push('u');
            }
        }
        for byte in chunk.invalid() {
            write!(output, "{PATH_ESCAPE}{byte:02X}").unwrap();
        }
    }
    output
}

/// Compiler-host bytes for Jai paths and arguments: native Unix bytes or
/// WTF-8 on Windows. Do not send this view to a Windows ANSI API.
pub fn path_to_bytes(path: &Path) -> Vec<u8> {
    path.as_os_str().as_encoded_bytes().to_vec()
}

/// Decode a path key for filesystem and process APIs.
pub fn path_from_string(path: &str) -> PathBuf {
    if !path.contains(PATH_ESCAPE) {
        return PathBuf::from(path);
    }
    let push = |bytes: &mut Vec<u8>, character: char| {
        bytes.extend_from_slice(character.encode_utf8(&mut [0; 4]).as_bytes());
    };
    let mut bytes = Vec::with_capacity(path.len());
    let mut characters = path.chars();
    while let Some(character) = characters.next() {
        if character != PATH_ESCAPE {
            push(&mut bytes, character);
            continue;
        }
        match characters.next() {
            Some('u') => push(&mut bytes, PATH_ESCAPE),
            Some(first) => {
                let second = characters.next();
                match second.and_then(|second| Some((first.to_digit(16)?, second.to_digit(16)?))) {
                    Some((high, low)) => bytes.push((high * 16 + low) as u8),
                    None => {
                        push(&mut bytes, PATH_ESCAPE);
                        push(&mut bytes, first);
                        if let Some(second) = second {
                            push(&mut bytes, second);
                        }
                    },
                }
            },
            None => push(&mut bytes, PATH_ESCAPE),
        }
    }
    // A literal, malformed key may contain escapes that cannot represent a
    // native Windows path. Preserve the spelling just as for malformed hex.
    crate::io::decode_path(&bytes).unwrap_or_else(|_| PathBuf::from(path))
}

/// Restore bytes previously produced by [`path_to_bytes`]. Panics on invalid
/// Windows encoding. For guest input use [`crate::io::try_path_from_bytes`].
pub fn path_from_bytes(bytes: &[u8]) -> PathBuf {
    crate::io::decode_path(bytes).expect("native path bytes")
}

/// Render a path key safely in human diagnostics. Valid Unicode remains
/// readable, terminal controls are escaped, and invalid bytes use hex.
pub fn path_display(path: &str) -> String {
    path_display_with_controls(path, true)
}

/// Render a path key as data for a machine record. Invalid path bytes remain
/// visible as hex escapes, while valid control characters remain data for the
/// serializer to encode.
pub fn path_display_for_machine(path: &str) -> String {
    path_display_with_controls(path, false)
}

pub(super) fn path_display_with_controls(path: &str, escape_controls: bool) -> String {
    let host = path_from_string(path);
    crate::io::display_bytes(host.as_os_str().as_encoded_bytes(), escape_controls)
}
