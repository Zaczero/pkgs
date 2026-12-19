//! Test-owned temporary directories.

use std::fs;
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};

/// Set to any value to keep the root of a test that panics, for inspection.
pub const KEEP_FAILED_ROOTS: &str = "JAI_TEST_KEEP_FAILED_ROOTS";

/// A fresh directory named `jai-test-<pid>-<random>-<label>`, removed with
/// everything in it when dropped, whether the test passes or panics. Removal
/// failures panic on normal drop and are reported without a second panic during
/// unwinding.
///
/// Randomized creation refuses an existing directory, so a stale root left by
/// a killed run is skipped rather than adopted. A child process sees the
/// directory only while the guard lives, so hold the guard in the parent for
/// the child's lifetime.
#[must_use = "dropping a TestRoot deletes its directory"]
pub struct TestRoot {
    path: PathBuf,
}

impl TestRoot {
    /// A root under the system temporary directory.
    pub fn new(label: &str) -> Self {
        Self::new_in(&std::env::temp_dir(), label)
    }

    /// A root under `base`, for a test that needs a particular filesystem.
    pub fn new_in(base: &Path, label: &str) -> Self {
        let label = label
            .chars()
            .map(|character| {
                if character.is_ascii_alphanumeric() || matches!(character, '-' | '_' | '.') {
                    character
                } else {
                    '_'
                }
            })
            .collect::<String>();
        let pid = std::process::id();
        let prefix = format!("jai-test-{pid}-");
        let suffix = format!("-{label}");
        let path = tempfile::Builder::new()
            .prefix(&prefix)
            .suffix(&suffix)
            .tempdir_in(base)
            .unwrap_or_else(|error| {
                panic!(
                    "cannot create test root in {} for label {label}: {error}",
                    base.display()
                )
            })
            .keep();
        Self { path }
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}

impl AsRef<Path> for TestRoot {
    fn as_ref(&self) -> &Path {
        &self.path
    }
}

impl std::ops::Deref for TestRoot {
    type Target = Path;

    fn deref(&self) -> &Path {
        &self.path
    }
}

impl Drop for TestRoot {
    #[expect(
        clippy::let_underscore_must_use,
        reason = "reporting during an existing panic must not trigger a second panic"
    )]
    fn drop(&mut self) {
        if std::thread::panicking() && std::env::var_os(KEEP_FAILED_ROOTS).is_some() {
            let _ = writeln!(
                std::io::stderr().lock(),
                "{KEEP_FAILED_ROOTS}: kept {}",
                self.path.display()
            );
            return;
        }
        match fs::remove_dir_all(&self.path) {
            Ok(()) => {},
            Err(error) if error.kind() == ErrorKind::NotFound => {},
            Err(error) if std::thread::panicking() => {
                let _ = writeln!(
                    std::io::stderr().lock(),
                    "cannot remove test root {}: {error}",
                    self.path.display()
                );
            },
            Err(error) => panic!("cannot remove test root {}: {error}", self.path.display()),
        }
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods, reason = "test fixture path assertions")]
mod tests {
    use std::process::Command;

    use super::*;

    const CHILD: &str = "JAI_TEST_ROOT_PANIC_CHILD";
    const CLEANUP_CHILD: &str = "JAI_TEST_ROOT_CLEANUP_CHILD";
    const PATH_LINE: &str = "test root at ";

    #[test]
    fn root_is_fresh_attributable_and_removed_with_its_contents() {
        let path = {
            let root = TestRoot::new("fresh/label");
            let name = root.file_name().unwrap().to_str().unwrap().to_owned();
            assert!(
                name.starts_with(&format!("jai-test-{}-", std::process::id())),
                "{name}"
            );
            assert!(name.ends_with("-fresh_label"), "{name}");
            assert_eq!(fs::read_dir(&root).unwrap().count(), 0);
            fs::create_dir(root.join("nested")).unwrap();
            fs::write(root.join("nested/file"), b"contents").unwrap();
            root.to_path_buf()
        };
        assert!(!path.exists(), "root leaked: {}", path.display());
    }

    #[test]
    fn roots_sharing_a_label_are_distinct_across_threads() {
        let paths = std::thread::scope(|scope| {
            let handles = (0..8)
                .map(|_| scope.spawn(|| TestRoot::new("shared")))
                .collect::<Vec<_>>();
            let roots = handles
                .into_iter()
                .map(|handle| handle.join().unwrap())
                .collect::<Vec<_>>();
            let paths = roots
                .iter()
                .map(|root| root.to_path_buf())
                .collect::<std::collections::BTreeSet<_>>();
            assert_eq!(paths.len(), roots.len());
            paths
        });
        assert!(paths.iter().all(|path| !path.exists()));
    }

    #[test]
    fn root_is_created_under_the_requested_base() {
        let base = TestRoot::new("base");
        let root = TestRoot::new_in(&base, "inner");
        assert_eq!(root.parent(), Some(base.path()));
        assert!(root.is_dir());
    }

    /// The child creates a root, reports it and panics; the parent observes
    /// whether unwinding removed it.
    #[test]
    fn panicking_test_removes_its_root_unless_asked_to_keep_it() {
        if std::env::var_os(CHILD).is_some() {
            let root = TestRoot::new("panicking");
            fs::write(root.join("evidence"), b"kept for inspection").unwrap();
            println!("{PATH_LINE}{}", root.display());
            panic!("exercise test root unwinding");
        }
        let run_child = |keep: bool| {
            let mut command = Command::new(std::env::current_exe().unwrap());
            command
                .args([
                    "--exact",
                    &crate::child_test_path!(
                        panicking_test_removes_its_root_unless_asked_to_keep_it
                    ),
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .env_remove(KEEP_FAILED_ROOTS);
            if keep {
                command.env(KEEP_FAILED_ROOTS, "1");
            }
            let output = command.output().unwrap();
            assert!(!output.status.success(), "child did not panic");
            let stdout = String::from_utf8_lossy(&output.stdout);
            let path = stdout
                .lines()
                .find_map(|line| line.strip_prefix(PATH_LINE))
                .unwrap_or_else(|| panic!("child reported no root: {stdout}"));
            (PathBuf::from(path), output.stderr)
        };

        let (removed, _) = run_child(false);
        assert!(
            !removed.exists(),
            "panicking root leaked: {}",
            removed.display()
        );

        let (kept, stderr) = run_child(true);
        let kept_evidence = fs::read(kept.join("evidence"));
        fs::remove_dir_all(&kept).unwrap();
        assert_eq!(kept_evidence.unwrap(), b"kept for inspection");
        assert!(
            String::from_utf8_lossy(&stderr).contains(&format!("kept {}", kept.display())),
            "keep notice missing: {}",
            String::from_utf8_lossy(&stderr)
        );
    }

    #[test]
    fn cleanup_errors_fail_tests_and_missing_roots_are_ignored() {
        if let Ok(mode) = std::env::var(CLEANUP_CHILD) {
            let root = TestRoot::new("cleanup");
            let path = root.path().to_owned();
            fs::remove_dir(&path).unwrap();
            match mode.as_str() {
                "failure" | "primary-panic" => fs::write(&path, b"not a directory").unwrap(),
                "missing" => {},
                _ => panic!("unknown child mode: {mode}"),
            }
            println!("{PATH_LINE}{}", path.display());
            if mode == "primary-panic" {
                panic!("primary test panic before cleanup");
            }
            return;
        }

        let run_child = |mode: &str| {
            let output = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    &crate::child_test_path!(
                        cleanup_errors_fail_tests_and_missing_roots_are_ignored
                    ),
                    "--nocapture",
                ])
                .env(CLEANUP_CHILD, mode)
                .env_remove(KEEP_FAILED_ROOTS)
                .output()
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            let path = stdout
                .lines()
                .find_map(|line| line.strip_prefix(PATH_LINE))
                .unwrap_or_else(|| panic!("child reported no root: {stdout}"));
            (
                output.status,
                PathBuf::from(path),
                stdout.into_owned(),
                String::from_utf8_lossy(&output.stderr).into_owned(),
            )
        };

        let (status, failed_cleanup, _, diagnostics) = run_child("failure");
        let reported_failure = diagnostics.contains(&format!(
            "cannot remove test root {}:",
            failed_cleanup.display()
        ));
        let cleanup_failed = failed_cleanup.is_file();
        if cleanup_failed {
            fs::remove_file(&failed_cleanup).unwrap();
        }
        assert!(
            !status.success(),
            "cleanup failure did not fail the child test: {diagnostics}"
        );
        assert!(
            reported_failure,
            "cleanup failure was not reported: {diagnostics}"
        );
        assert!(
            cleanup_failed,
            "cleanup unexpectedly removed {failed_cleanup:?}"
        );

        let (status, missing_root, _, diagnostics) = run_child("missing");
        assert!(status.success(), "child failed: {diagnostics}");
        assert!(
            !diagnostics.contains("cannot remove test root"),
            "missing root was reported as a cleanup failure: {diagnostics}"
        );
        assert!(!missing_root.exists());

        let (status, failed_cleanup, stdout, diagnostics) = run_child("primary-panic");
        let reported_primary_panic =
            format!("{stdout}\n{diagnostics}").contains("primary test panic before cleanup");
        let reported_cleanup_failure = diagnostics.contains(&format!(
            "cannot remove test root {}:",
            failed_cleanup.display()
        ));
        let cleanup_failed = failed_cleanup.is_file();
        if cleanup_failed {
            fs::remove_file(&failed_cleanup).unwrap();
        }
        assert!(
            !status.success(),
            "child did not preserve the primary test failure: {diagnostics}"
        );
        assert!(
            status.code().is_some(),
            "cleanup failure caused the child to abort: {diagnostics}"
        );
        assert!(
            reported_primary_panic,
            "primary panic was lost: stdout={stdout}\nstderr={diagnostics}"
        );
        assert!(
            reported_cleanup_failure,
            "cleanup failure was not reported during unwinding: {diagnostics}"
        );
        assert!(
            cleanup_failed,
            "cleanup unexpectedly removed {failed_cleanup:?}"
        );
    }
}
