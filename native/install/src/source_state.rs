//! Lifecycle of one component's private CMake source, build and install tree.

use std::path::{Path, PathBuf};
use std::{fs, io};

/// One bounded mutable tree beneath a Cargo build script's private `OUT_DIR`.
/// Only a completed, matching resolved recipe may reuse its contents.
pub struct SourceState<'a> {
    root: PathBuf,
    identity: Option<&'a str>,
    compatible: bool,
}

impl<'a> SourceState<'a> {
    /// Invalidate incompatible or unidentified state before starting CMake.
    /// `None` is the ordinary ambient path: if Cargo reruns this script, its
    /// native inputs cannot be proven unchanged. Fresh Cargo runs skip this
    /// function altogether. Catalog selection does not enter this identity.
    pub fn prepare(out_dir: &Path, identity: Option<&'a str>) -> io::Result<Self> {
        let root = out_dir.join("gometry-native-source");
        let record = root.join(".completed-recipe");
        let exists = match fs::symlink_metadata(&root) {
            Ok(meta) if meta.is_dir() => true,
            Ok(_) => {
                return Err(io::Error::other(
                    "native source root is not an owned directory",
                ));
            },
            Err(err) if err.kind() == io::ErrorKind::NotFound => false,
            Err(err) => return Err(err),
        };
        let compatible = exists
            && identity.is_some_and(|key| {
                fs::read_to_string(&record).is_ok_and(|previous| previous == key)
            });
        if compatible {
            // Interruptions must not certify a later native build.
            fs::remove_file(&record)?;
        } else {
            if exists {
                fs::remove_dir_all(&root)?;
            }
            fs::create_dir(&root)?;
        }
        Ok(Self {
            root,
            identity,
            compatible,
        })
    }

    /// Source-owned working root. Never install a catalog payload here.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Whether the previous complete source/build/install tree matched.
    pub const fn is_compatible(&self) -> bool {
        self.compatible
    }

    /// Commit compatibility only after all produced files have been checked.
    pub fn finish(self) -> io::Result<()> {
        if let Some(key) = self.identity {
            let pending = self.root.join(".pending-recipe");
            fs::write(&pending, key)?;
            fs::rename(pending, self.root.join(".completed-recipe"))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Scratch(PathBuf);

    impl Scratch {
        fn new(name: &str) -> Self {
            let root = std::env::temp_dir().join(format!(
                "gometry-native-state-{}-{name}",
                std::process::id()
            ));
            fs::create_dir(&root).unwrap();
            Self(root)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            drop(fs::remove_dir_all(&self.0));
        }
    }

    #[test]
    fn preserves_only_completed_identical_native_state() {
        let scratch = Scratch::new("transitions");
        let a = SourceState::prepare(&scratch.0, Some("recipe-a")).unwrap();
        let nested = a.root().join("build/generated.c");
        fs::create_dir(nested.parent().unwrap()).unwrap();
        fs::write(&nested, "old generated source").unwrap();
        a.finish().unwrap();

        let a_again = SourceState::prepare(&scratch.0, Some("recipe-a")).unwrap();
        assert!(a_again.is_compatible());
        assert_eq!(fs::read_to_string(&nested).unwrap(), "old generated source");
        a_again.finish().unwrap();

        let b = SourceState::prepare(&scratch.0, Some("recipe-b")).unwrap();
        assert!(!b.is_compatible());
        assert!(!nested.exists());
        let install = b.root().join("installed-archive");
        fs::write(&install, "recipe b archive").unwrap();
        b.finish().unwrap();

        let stock = SourceState::prepare(&scratch.0, None).unwrap();
        assert!(!stock.is_compatible());
        assert!(!install.exists());
        fs::write(&install, "ordinary stock archive").unwrap();
        stock.finish().unwrap();
        assert!(
            !SourceState::prepare(&scratch.0, Some("recipe-b"))
                .unwrap()
                .is_compatible()
        );
        assert!(!install.exists());
    }

    #[cfg(unix)]
    #[test]
    fn refuses_matching_record_through_an_unowned_symlink() {
        let scratch = Scratch::new("unowned");
        let outside = scratch.0.join("different-tree");
        fs::create_dir(&outside).unwrap();
        let marker = outside.join(".completed-recipe");
        fs::write(&marker, "recipe-a").unwrap();
        std::os::unix::fs::symlink(&outside, scratch.0.join("gometry-native-source")).unwrap();
        assert!(SourceState::prepare(&scratch.0, Some("recipe-a")).is_err());
        assert_eq!(fs::read_to_string(marker).unwrap(), "recipe-a");
    }
}
