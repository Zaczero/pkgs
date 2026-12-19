//! Compiler distribution layout and derived paths.
//!
//! A compiler distribution owns the modules and installed support files used
//! by its compiler. The current working directory and project import roots do
//! not participate in identifying that distribution.

use std::path::{Path, PathBuf};

fn path_metadata(path: &Path) -> Result<Option<std::fs::Metadata>, String> {
    crate::if_present(std::fs::metadata(path))
        .map_err(|error| format!("cannot inspect {}: {error}", path.display()))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DistributionLayout {
    Development,
    Installed,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompilerDistribution {
    root: PathBuf,
    layout: DistributionLayout,
}

impl CompilerDistribution {
    /// Installed tool names follow the compiler host, not the output target.
    pub const COMPILER_FILENAME: &'static str = if cfg!(windows) { "jai.exe" } else { "jai" };
    pub const LLD_FILENAME: &'static str = if cfg!(windows) {
        "lld.exe"
    } else if cfg!(target_os = "macos") {
        "lld"
    } else {
        "lld-linux"
    };
    pub const LLVM_AR_FILENAME: &'static str = if cfg!(windows) {
        "llvm-ar.exe"
    } else {
        "llvm-ar"
    };

    /// Discover the running compiler or companion tool, independent of argv[0].
    pub fn current() -> Result<Self, String> {
        let executable = std::env::current_exe()
            .map_err(|error| format!("cannot determine compiler executable: {error}"))?;
        Self::from_executable(&executable)
    }

    /// Construct an installed distribution from its compiler-home directory.
    pub fn installed(root: &Path) -> Result<Self, String> {
        Self::from_root_and_layout(root, DistributionLayout::Installed)
    }

    /// Construct a development distribution from its source checkout.
    fn development(root: &Path) -> Result<Self, String> {
        Self::from_root_and_layout(root, DistributionLayout::Development)
    }

    fn from_root_and_layout(root: &Path, layout: DistributionLayout) -> Result<Self, String> {
        if !root.is_absolute() {
            return Err(format!(
                "compiler distribution root is not absolute: {}",
                root.display()
            ));
        }
        let root = std::fs::canonicalize(root).map_err(|error| {
            format!(
                "cannot canonicalize compiler distribution root {}: {error}",
                root.display()
            )
        })?;
        if !path_metadata(&root)?.is_some_and(|metadata| metadata.is_dir()) {
            return Err(format!(
                "compiler distribution root is not a directory: {}",
                root.display()
            ));
        }
        let distribution = Self { root, layout };
        distribution.validate_layout()?;
        Ok(distribution)
    }

    fn validate_layout(&self) -> Result<(), String> {
        if let Some(bin) = self.bin_directory()
            && !path_metadata(&bin)?.is_some_and(|metadata| metadata.is_dir())
        {
            return Err(format!(
                "installed compiler distribution has no bin directory: {}",
                self.root.display()
            ));
        }
        if !path_metadata(&self.module_root())?.is_some_and(|metadata| metadata.is_dir()) {
            return Err(format!(
                "compiler distribution has no modules directory: {}",
                self.module_root().display()
            ));
        }
        // Compiler-seeded declarations still require their owned
        // Preload file here, so source discovery never borrows another tree.
        let preload = self.module_root().join("Preload").join("module.jai");
        if !path_metadata(&preload)?.is_some_and(|metadata| metadata.is_file()) {
            return Err(format!(
                "compiler distribution has no Preload module file: {}",
                preload.display()
            ));
        }
        Ok(())
    }

    /// Resolve an absolute compiler or companion tool path, following symlinks.
    ///
    /// An executable under `<home>/bin` is installed and must have
    /// `<home>/modules`. A Cargo-built executable elsewhere uses the checkout
    /// that produced it, wherever Cargo placed the binary.
    pub fn from_executable(executable: &Path) -> Result<Self, String> {
        if !executable.is_absolute() {
            return Err(format!(
                "compiler executable is not absolute: {}",
                executable.display()
            ));
        }
        let executable = std::fs::canonicalize(executable).map_err(|error| {
            format!(
                "cannot canonicalize compiler executable {}: {error}",
                executable.display()
            )
        })?;
        let installed = executable
            .parent()
            .filter(|bin| bin.file_name().is_some_and(|name| name == "bin"))
            .and_then(Path::parent);
        if let Some(root) = installed {
            Self::installed(root)
        } else {
            let checkout = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
            Self::development(&checkout).map_err(|error| {
                format!(
                    "compiler executable {} is not installed and its build checkout {} is unusable: {error}",
                    executable.display(),
                    checkout.display()
                )
            })
        }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn layout(&self) -> DistributionLayout {
        self.layout
    }

    /// Modules shipped with this compiler distribution.
    pub fn module_root(&self) -> PathBuf {
        self.root.join("modules")
    }

    /// Installed tools live beside the compiler. Cargo builds use tool discovery.
    pub fn bin_directory(&self) -> Option<PathBuf> {
        (self.layout == DistributionLayout::Installed).then(|| self.root.join("bin"))
    }

    /// Installed compiler archives. Development archives come from Cargo's
    /// exact artifact paths instead.
    pub fn archive_directory(&self) -> Option<PathBuf> {
        (self.layout == DistributionLayout::Installed).then(|| self.root.join("lib/jai"))
    }

    /// Debugger scripts installed with the compiler or stored in its checkout.
    pub fn debugger_directory(&self) -> PathBuf {
        match self.layout {
            DistributionLayout::Development => self.root.join("crates/jai_driver/debugger"),
            DistributionLayout::Installed => self.root.join("lib/jai"),
        }
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods, reason = "test fixture path assertions")]
mod tests {
    use std::fs;

    use super::*;

    fn checkout() -> PathBuf {
        fs::canonicalize(Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")).unwrap()
    }

    #[test]
    fn installed_distribution_uses_home_modules_and_private_library_directory() {
        let root = jai_test_support::TestRoot::new("compiler-paths-install");
        let modules = root.join("modules");
        fs::create_dir_all(&modules).unwrap();
        fs::create_dir_all(modules.join("Preload")).unwrap();
        fs::write(modules.join("Preload").join("module.jai"), b"").unwrap();
        fs::create_dir_all(root.join("bin")).unwrap();
        fs::create_dir_all(root.join("lib/jai/modules")).unwrap();

        let distribution = CompilerDistribution::installed(root.path()).unwrap();
        assert_eq!(distribution.layout(), DistributionLayout::Installed);
        assert_eq!(
            distribution.module_root(),
            fs::canonicalize(modules).unwrap()
        );
        assert_eq!(
            distribution.archive_directory(),
            Some(fs::canonicalize(root.join("lib/jai")).unwrap())
        );
        assert_eq!(
            distribution.debugger_directory(),
            fs::canonicalize(root.join("lib/jai")).unwrap()
        );
    }

    #[test]
    fn development_distribution_derives_checkout_modules_and_debugger_paths() {
        let root = checkout();
        let distribution = CompilerDistribution::development(&root).unwrap();
        assert_eq!(distribution.layout(), DistributionLayout::Development);
        assert_eq!(distribution.root(), root);
        assert_eq!(distribution.module_root(), root.join("modules"));
        assert_eq!(distribution.bin_directory(), None);
        assert_eq!(distribution.archive_directory(), None);
        assert_eq!(
            distribution.debugger_directory(),
            root.join("crates/jai_driver/debugger")
        );
    }

    #[test]
    fn installed_distribution_requires_home_modules_even_if_legacy_tree_exists() {
        let root = jai_test_support::TestRoot::new("compiler-paths-no-home-modules");
        fs::create_dir_all(root.join("bin")).unwrap();
        fs::create_dir_all(root.join("lib/jai/modules")).unwrap();

        let error = CompilerDistribution::installed(root.path()).unwrap_err();
        assert!(
            error.contains(
                &fs::canonicalize(root.path())
                    .unwrap()
                    .join("modules")
                    .display()
                    .to_string()
            ),
            "{error}"
        );
    }

    #[test]
    fn installed_distribution_requires_its_preload_source() {
        let root = jai_test_support::TestRoot::new("compiler-paths-no-preload");
        fs::create_dir_all(root.join("bin")).unwrap();
        fs::create_dir_all(root.join("modules")).unwrap();

        let error = CompilerDistribution::installed(root.path()).unwrap_err();
        assert!(
            error.contains(
                &fs::canonicalize(root.path())
                    .unwrap()
                    .join("modules")
                    .join("Preload")
                    .join("module.jai")
                    .display()
                    .to_string()
            ),
            "{error}"
        );
    }

    #[test]
    fn executable_layout_is_selected_by_executable_provenance() {
        let root = jai_test_support::TestRoot::new("compiler-paths-executable");
        let installed_modules = root.join("install/modules");
        let installed_bin = root.join("install/bin");
        fs::create_dir_all(installed_modules.join("Preload")).unwrap();
        fs::write(installed_modules.join("Preload").join("module.jai"), b"").unwrap();
        fs::create_dir_all(&installed_bin).unwrap();
        let installed_executable = installed_bin.join(CompilerDistribution::COMPILER_FILENAME);
        fs::write(&installed_executable, b"").unwrap();
        let installed = CompilerDistribution::from_executable(&installed_executable).unwrap();
        assert_eq!(
            installed.root(),
            fs::canonicalize(root.join("install")).unwrap()
        );
        assert_eq!(installed.layout(), DistributionLayout::Installed);

        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;
            let alias = root.join("invoked/jai");
            fs::create_dir_all(alias.parent().unwrap()).unwrap();
            symlink(&installed_executable, &alias).unwrap();
            assert_eq!(
                CompilerDistribution::from_executable(&alias).unwrap(),
                installed
            );
        }

        let elsewhere = root.join("elsewhere");
        fs::create_dir_all(&elsewhere).unwrap();
        let checkout_executable = elsewhere.join(CompilerDistribution::COMPILER_FILENAME);
        fs::write(&checkout_executable, b"").unwrap();
        let development = CompilerDistribution::from_executable(&checkout_executable).unwrap();
        assert_eq!(development.root(), checkout());
        assert_eq!(development.layout(), DistributionLayout::Development);
    }

    #[test]
    fn discovery_does_not_consult_the_working_directory() {
        let error = CompilerDistribution::from_executable(
            Path::new("bin")
                .join(CompilerDistribution::COMPILER_FILENAME)
                .as_path(),
        )
        .unwrap_err();
        assert!(error.contains("not absolute"), "{error}");
        #[cfg(windows)]
        for path in [r"C:bin\jai.exe", r"\bin\jai.exe"] {
            let error = CompilerDistribution::from_executable(Path::new(path)).unwrap_err();
            assert!(error.contains("not absolute"), "{error}");
        }
    }

    #[test]
    fn installed_tools_find_their_own_prefix_without_a_checkout_or_compiler() {
        let root = jai_test_support::TestRoot::new("compiler-paths-tools");
        let home = root.join("Jai 工具");
        let bin = home.join("bin");
        let preload = home.join("modules").join("Preload");
        fs::create_dir_all(&preload).unwrap();
        fs::write(preload.join("module.jai"), b"").unwrap();
        fs::create_dir_all(&bin).unwrap();
        let installed = CompilerDistribution::installed(&home).unwrap();
        assert_eq!(
            installed.bin_directory(),
            Some(fs::canonicalize(&bin).unwrap())
        );
        let names = [
            CompilerDistribution::COMPILER_FILENAME,
            CompilerDistribution::LLD_FILENAME,
            CompilerDistribution::LLVM_AR_FILENAME,
        ];
        #[cfg(windows)]
        assert_eq!(names, ["jai.exe", "lld.exe", "llvm-ar.exe"]);
        #[cfg(target_os = "macos")]
        assert_eq!(names, ["jai", "lld", "llvm-ar"]);
        #[cfg(target_os = "linux")]
        assert_eq!(names, ["jai", "lld-linux", "llvm-ar"]);
        for name in &names[1..] {
            let tool = bin.join(name);
            fs::write(&tool, b"").unwrap();
            assert_eq!(
                CompilerDistribution::from_executable(&tool).unwrap(),
                installed
            );
        }
    }

    #[test]
    fn installed_executable_with_only_the_legacy_modules_tree_is_rejected() {
        let root = jai_test_support::TestRoot::new("compiler-paths-broken-install");
        fs::create_dir_all(root.join("bin")).unwrap();
        fs::create_dir_all(root.join("lib/jai/modules")).unwrap();
        let executable = root
            .join("bin")
            .join(CompilerDistribution::COMPILER_FILENAME);
        fs::write(&executable, b"").unwrap();

        let error = CompilerDistribution::from_executable(&executable).unwrap_err();
        assert!(error.contains("modules directory"), "{error}");
        assert!(
            error.contains(
                &fs::canonicalize(root.path())
                    .unwrap()
                    .join("modules")
                    .display()
                    .to_string()
            )
        );
    }
}
