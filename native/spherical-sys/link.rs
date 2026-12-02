//! Validate the installed CMake graph before emitting any Cargo link metadata.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::{fs, io};

const MANIFEST: &str = "native-libraries.txt";

/// The complete static closure in CMake's dependency order.
pub(super) struct Libraries {
    directory: PathBuf,
    archives: Vec<String>,
}

impl Libraries {
    /// Admit a complete install, rejecting missing, surplus or duplicate archives.
    /// The manifest supplies link order, never a fallback directory scan.
    pub(super) fn read(install: &Path, environment: &str) -> io::Result<Self> {
        let directory = install.join("lib");
        let manifest = install.join(MANIFEST);
        let invalid = |reason| io::Error::new(io::ErrorKind::InvalidData, reason);
        if !fs::symlink_metadata(install)?.is_dir()
            || !fs::symlink_metadata(&directory)?.is_dir()
            || !fs::symlink_metadata(&manifest)?.is_file()
        {
            return Err(invalid(format!(
                "invalid S2 install at {}",
                install.display()
            )));
        }

        let mut installed = BTreeMap::new();
        for entry in fs::read_dir(&directory)? {
            let entry = entry?;
            let bad_entry = || {
                invalid(format!(
                    "unexpected S2 install entry: {}",
                    entry.path().display()
                ))
            };
            let filename = entry.file_name().into_string().map_err(|_| bad_entry())?;
            let name = archive_link_name(&filename, environment).ok_or_else(bad_entry)?;
            if !entry.file_type()?.is_file()
                || installed.insert(name.to_owned(), filename).is_some()
            {
                return Err(invalid(format!(
                    "invalid or duplicate S2 archive: {}",
                    entry.path().display()
                )));
            }
        }

        let contents = fs::read_to_string(&manifest)?;
        let mut archives = Vec::new();
        for name in contents.lines() {
            if installed.remove(name).is_none() {
                return Err(invalid(format!(
                    "{}: missing or repeated S2 archive {name:?}",
                    manifest.display()
                )));
            }
            archives.push(name.to_owned());
        }
        if archives.is_empty() {
            return Err(invalid(format!("empty S2 graph: {}", manifest.display())));
        }
        if !installed.is_empty() {
            return Err(invalid(format!(
                "{} omits installed S2 archives: {:?}",
                manifest.display(),
                installed.keys().collect::<Vec<_>>()
            )));
        }
        Ok(Self {
            directory,
            archives,
        })
    }

    /// Publish the validated static closure followed by the target's runtime libraries.
    pub(super) fn emit(&self, target: &str, environment: &str) {
        println!(
            "cargo:rustc-link-search=native={}",
            self.directory.display()
        );
        for archive in &self.archives {
            println!("cargo:rustc-link-lib=static={archive}");
        }
        if environment != "msvc" {
            println!(
                "cargo:rustc-link-lib={}",
                if target == "macos" { "c++" } else { "stdc++" }
            );
            if target != "windows" {
                println!("cargo:rustc-link-lib=pthread");
            }
            if target == "linux" {
                for library in ["dl", "m", "rt"] {
                    println!("cargo:rustc-link-lib={library}");
                }
            }
        }
    }
}

/// Decode only filenames the target linker can resolve by a bare Cargo link name.
fn archive_link_name<'a>(filename: &'a str, environment: &str) -> Option<&'a str> {
    // MSVC Rust also accepts Unix-style archive filenames.
    let name = match filename
        .strip_prefix("lib")
        .and_then(|name| name.strip_suffix(".a"))
    {
        Some(name) => name,
        None if environment == "msvc" => filename.strip_suffix(".lib")?,
        None => return None,
    };
    (!name.is_empty()
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.')))
    .then_some(name)
}
