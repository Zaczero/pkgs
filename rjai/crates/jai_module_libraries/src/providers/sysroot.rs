//! Content identity of the explicit SDK selected by a FreeType producer.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};

use super::inventory::{digest_hex, hash_field};
use crate::ProviderError;

const CONTENT_TAG: &str = "tree-blake3-v1:";

pub(super) fn is_content_identity(value: &str) -> bool {
    value.strip_prefix(CONTENT_TAG).is_some_and(|hex| {
        hex.len() == 64
            && hex
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
    })
}

/// Identify an absolute, stable SDK tree for the FreeType build receipt.
///
/// Entry names, kinds and bytes determine identity; location, timestamps and
/// ownership do not. Resolve symlinks (including SDK links to external toolchain
/// inputs) to cover the contents visible to the compiler, not just link text.
/// A link to its own directory records that relationship, not another copy
/// of the tree. Unresolved links contribute their link text. Other cycles
/// and I/O failures are errors. Keep the SDK and its referents stable for
/// the duration of the build or generation operation.
pub fn freetype_sysroot_identity(root: &Path) -> Result<String, ProviderError> {
    if !root.is_absolute() {
        return Err(ProviderError::new(format!(
            "FreeType sysroot must be an absolute directory: {}",
            root.display()
        )));
    }
    let root = root
        .canonicalize()
        .map_err(|error| ProviderError::input_io(root, error))?;
    if !fs::metadata(&root)
        .map_err(|error| ProviderError::input_io(&root, error))?
        .is_dir()
    {
        return Err(ProviderError::new(format!(
            "FreeType sysroot is not a directory: {}",
            root.display()
        )));
    }
    let id = SysrootTree::default().digest(&root)?;
    Ok(format!("{CONTENT_TAG}{}", digest_hex(id.as_bytes())))
}

#[derive(Default)]
struct SysrootTree {
    // Several spellings may refer to a single SDK directory or large archive.
    complete: BTreeMap<PathBuf, blake3::Hash>,
    visiting: BTreeSet<PathBuf>,
}

impl SysrootTree {
    fn digest(&mut self, path: &Path) -> Result<blake3::Hash, ProviderError> {
        if let Some(id) = self.complete.get(path) {
            return Ok(*id);
        }
        if !self.visiting.insert(path.to_owned()) {
            return Err(ProviderError::new(format!(
                "directory symlink cycle in FreeType sysroot at {}",
                path.display()
            )));
        }
        let id = self.read_entry(path)?;
        self.visiting.remove(path);
        self.complete.insert(path.to_owned(), id);
        Ok(id)
    }

    fn read_entry(&mut self, path: &Path) -> Result<blake3::Hash, ProviderError> {
        let input_error = |error| ProviderError::input_io(path, error);
        let kind = fs::symlink_metadata(path).map_err(input_error)?.file_type();
        let mut hasher = blake3::Hasher::new();
        if kind.is_file() {
            hasher.update(b"file\0");
            hasher
                .update_reader(File::open(path).map_err(input_error)?)
                .map_err(input_error)?;
        } else if kind.is_dir() {
            hasher.update(b"directory\0");
            let mut names = fs::read_dir(path)
                .map_err(input_error)?
                .map(|entry| entry.map(|entry| entry.file_name()))
                .collect::<io::Result<Vec<_>>>()
                .map_err(input_error)?;
            names.sort_unstable();
            for name in names {
                hash_field(&mut hasher, name.as_encoded_bytes());
                let id = self.digest(&path.join(name))?;
                hasher.update(id.as_bytes());
            }
        } else if kind.is_symlink() {
            match path.canonicalize() {
                // Some SDKs provide a second include spelling via `name -> .`.
                // The enclosing digest already covers every reachable child.
                Ok(referent) if path.parent() == Some(referent.as_path()) => {
                    hasher.update(b"containing directory symlink\0");
                },
                Ok(referent) => {
                    hasher.update(b"symlink\0");
                    let id = self.digest(&referent)?;
                    hasher.update(id.as_bytes());
                },
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    hasher.update(b"unresolved symlink\0");
                    hasher.update(
                        fs::read_link(path)
                            .map_err(input_error)?
                            .as_os_str()
                            .as_encoded_bytes(),
                    );
                },
                Err(error) => return Err(input_error(error)),
            }
        } else {
            return Err(ProviderError::new(format!(
                "unsupported special file in FreeType sysroot: {}",
                path.display()
            )));
        }
        Ok(hasher.finalize())
    }
}
