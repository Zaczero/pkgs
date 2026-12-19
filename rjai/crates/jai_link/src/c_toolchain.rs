//! C startup and library inputs used by ELF links.

pub(crate) mod aarch64;
mod linux_x64;

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};

use jai_module_libraries::Aarch64Sysroot;
use jai_semantic_model::{FrozenTarget, Target, TripleEnv};

use crate::invocation::{command_string, invoke_query, require_success};
use crate::tool_resolution::ToolResolution;
use crate::{Aarch64Environment, LinkControl, LinkError};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct CompilerInvocation {
    executable: PathBuf,
    arguments: Vec<OsString>,
    target_sysroot: Option<PathBuf>,
}

pub(crate) struct TargetCInputs(CInputSource);

enum CInputSource {
    Driver(CompilerInvocation),
    Sysroot(Aarch64CInputs),
    LinuxX64(linux_x64::Sysroot),
}

struct Aarch64CInputs {
    sysroot: Aarch64Sysroot,
    triple: String,
    clang: Option<OsString>,
}

impl TargetCInputs {
    pub(crate) fn for_target(
        target: &FrozenTarget,
        environment: Option<&Aarch64Environment>,
        control: &mut LinkControl<'_>,
    ) -> Result<Self, LinkError> {
        if target.physical() == Target::HOST && target.triple().environment() == TripleEnv::Gnu {
            return Ok(Self(CInputSource::Driver(CompilerInvocation {
                executable: configured_native_compiler(),
                arguments: Vec::new(),
                target_sysroot: None,
            })));
        }
        if target.physical() == Target::LinuxX64 && target.triple().environment() == TripleEnv::Gnu
        {
            control.check_admission()?;
            return linux_x64::Sysroot::discover(std::env::var_os(linux_x64::VARIABLE), control)
                .map(CInputSource::LinuxX64)
                .map(Self);
        }
        if target.physical() != Target::LinuxArm64
            || target.triple().environment() != TripleEnv::Gnu
        {
            return Err(LinkError::MissingTargetArchive {
                target: target.physical(),
                kind: "target C toolchain",
            });
        }
        let environment = environment.ok_or(LinkError::MissingTargetArchive {
            target: target.physical(),
            kind: "target C toolchain",
        })?;
        let source = aarch64::Source::discover(environment)?;
        let clang = matches!(source, aarch64::Source::Staged(_))
            .then(|| std::env::var_os("JAI_CLANG"))
            .flatten();
        Ok(Self(CInputSource::Sysroot(Aarch64CInputs {
            sysroot: source.resolve(control.reborrow_without_observer())?,
            triple: target.codegen_triple().to_owned(),
            clang,
        })))
    }

    pub(crate) fn file(&self, name: &str, control: LinkControl<'_>) -> Result<PathBuf, LinkError> {
        match &self.0 {
            CInputSource::Driver(driver) => driver.file(name, control),
            CInputSource::Sysroot(inputs) => inputs.file(name, control),
            CInputSource::LinuxX64(inputs) => {
                control.check_admission()?;
                Ok(inputs.file(name))
            },
        }
    }

    pub(crate) fn system_library_directory(
        &self,
        control: LinkControl<'_>,
    ) -> Result<PathBuf, LinkError> {
        let libc = self.file("libc.so", control)?;
        Ok(libc.parent().map_or(libc.clone(), Path::to_path_buf))
    }

    pub(crate) fn target_sysroot(&self) -> Option<&Path> {
        match &self.0 {
            CInputSource::Driver(_) => None,
            CInputSource::LinuxX64(inputs) => Some(&inputs.root),
            CInputSource::Sysroot(inputs) => {
                (inputs.sysroot.root != Path::new("/")).then_some(inputs.sysroot.root.as_path())
            },
        }
    }

    /// The named library search needs libc first; otherwise the hosted ABI
    /// searches the GCC directories first. Diagnose in that order even when
    /// the two independent host driver queries overlap.
    pub(crate) fn runtime_directories(
        &self,
        libc_first: bool,
        jobs: jai_base::WorkerCap,
        control: &mut LinkControl<'_>,
    ) -> Result<Vec<PathBuf>, LinkError> {
        let files = if libc_first {
            let (libc, gcc) = self.resolve_pair(
                control,
                jobs,
                |control| self.file("libc.so", control),
                "libgcc.a",
            )?;
            let eh = self.file("libgcc_eh.a", control.reborrow_without_observer())?;
            [libc, gcc, eh]
        } else {
            let ([gcc, eh], libc) = self.resolve_pair(
                control,
                jobs,
                |mut control| {
                    let gcc = self.file("libgcc.a", control.reborrow())?;
                    let eh = self.file("libgcc_eh.a", control)?;
                    Ok([gcc, eh])
                },
                "libc.so",
            )?;
            [gcc, eh, libc]
        };
        let mut directories = Vec::new();
        for file in files {
            if let Some(parent) = file.parent()
                && !directories.iter().any(|existing| existing == parent)
            {
                directories.push(parent.to_path_buf());
            }
        }
        Ok(directories)
    }

    /// Run only the independent driver probe in the background. Handle its
    /// answer (including sibling discovery and cache publication) in order.
    fn resolve_pair<A>(
        &self,
        control: &mut LinkControl<'_>,
        jobs: jai_base::WorkerCap,
        first: impl FnOnce(LinkControl<'_>) -> Result<A, LinkError>,
        second: &str,
    ) -> Result<(A, PathBuf), LinkError> {
        control.check_admission()?;
        // A cancellation token has exclusive custody of one process group.
        // Never fan it out. A staged SDK needs only direct file lookups.
        let parallel = match &self.0 {
            CInputSource::Driver(driver)
                if control.cancellation.is_none()
                    && driver.needs_both_queries()
                    && jobs.workers_for(2, None) == 2 =>
            {
                Some(driver)
            },
            _ => None,
        };
        let Some(driver) = parallel else {
            return Ok((
                first(control.reborrow_without_observer())?,
                self.file(second, control.reborrow_without_observer())?,
            ));
        };
        std::thread::scope(|scope| {
            let (stop, mut cancellation) = crate::link_cancellation();
            let files = crate::FileCustody::default();
            let worker_files = files.clone();
            let worker = std::thread::Builder::new().spawn_scoped(scope, move || {
                driver.query(second, LinkControl {
                    cancellation: Some(&mut cancellation),
                    observer: None,
                    files: worker_files,
                })
            });
            let primary = first(control.reborrow_without_observer());
            let Ok(handle) = worker else {
                // No OS thread available; no second query was issued.
                return Ok((
                    primary?,
                    self.file(second, control.reborrow_without_observer())?,
                ));
            };
            if primary.is_err() {
                // Don't let a stuck second query hide the first error. Its owner
                // records any signal delivery failures before the join returns.
                drop(stop.cancel());
            }
            let secondary = handle.join().expect("C input lookup worker panicked");
            control.files.merge(files.snapshot());
            let primary = primary?;
            let path = secondary?;
            control.check_admission()?;
            Ok((primary, driver.record(second, path)?))
        })
    }
}

impl Aarch64CInputs {
    fn file(&self, name: &str, control: LinkControl<'_>) -> Result<PathBuf, LinkError> {
        control.check_admission()?;
        // The staged SDK already contains the inputs a C driver would report.
        // Consult an explicitly configured driver only for a missing input.
        let searched = [&self.sysroot.gcc_directory, &self.sysroot.libc_directory]
            .map(|directory| directory.join(name));
        for candidate in &searched {
            if crate::path_is_file(candidate)? {
                control.check_admission()?;
                return Ok(candidate.clone());
            }
        }
        let Some(clang) = &self.clang else {
            let [gcc, libc] = searched;
            return Err(LinkError::Target(format!(
                "AArch64 sysroot is missing `{name}`; searched {} and {}",
                gcc.display(),
                libc.display(),
            )));
        };
        let path = std::env::var_os("PATH")
            .map(|value| std::env::split_paths(&value).collect::<Vec<_>>())
            .unwrap_or_default();
        let executable =
            ToolResolution::discover("clang", "JAI_CLANG", Some(clang.clone()), &path).resolve()?;
        CompilerInvocation::target(executable, &self.triple, self.sysroot.root.clone())
            .file(name, control)
    }
}

static RESOLVED: std::sync::Mutex<BTreeMap<(CompilerInvocation, String), PathBuf>> =
    std::sync::Mutex::new(BTreeMap::new());

impl CompilerInvocation {
    fn target(executable: PathBuf, triple: &str, sysroot: PathBuf) -> Self {
        let mut root = OsString::from("--sysroot=");
        root.push(&sysroot);
        let mut gcc = OsString::from("--gcc-toolchain=");
        gcc.push(sysroot.join("usr"));
        Self {
            executable,
            arguments: vec![OsString::from(format!("--target={triple}")), root, gcc],
            target_sysroot: Some(sysroot),
        }
    }

    fn needs_both_queries(&self) -> bool {
        let cache = RESOLVED.lock().expect("compiler files");
        ["libc.so", "libgcc.a"]
            .iter()
            .all(|name| !cache.contains_key(&(self.clone(), (*name).to_owned())))
    }

    fn file(&self, name: &str, mut control: LinkControl<'_>) -> Result<PathBuf, LinkError> {
        control.check_admission()?;
        let key = (self.clone(), name.to_owned());
        let cached = RESOLVED.lock().expect("compiler files").get(&key).cloned();
        if let Some(path) = cached {
            control.check_admission()?;
            return Ok(path);
        }
        let path = self.query(name, control.reborrow())?;
        control.check_admission()?;
        self.record(name, path)
    }

    fn query(&self, name: &str, control: LinkControl<'_>) -> Result<PathBuf, LinkError> {
        let mut arguments = self.arguments.clone();
        arguments.push(OsString::from(format!("-print-file-name={name}")));
        invoke_query(&self.executable, &arguments, control, |output| {
            require_success(&self.executable, &arguments, &output, self.target_sysroot.is_none().then_some(name))?;
            let path = PathBuf::from(compiler_output(output.stdout)?);
            // GCC and Clang echo the input on a miss. Never resolve that
            // sentinel against the project's working directory.
            if path.as_os_str() == name || !crate::path_is_file(&path)? {
                if let Some(sysroot) = &self.target_sysroot {
                    return Err(LinkError::Target(format!(
                        "AArch64 sysroot {} is missing `{name}`; configured compiler {} reported {}",
                        sysroot.display(),
                        self.executable.display(),
                        path.display(),
                    )));
                }
                return Err(LinkError::MissingCompilerInput {
                    compiler: self.executable.clone(),
                    name: name.to_owned(),
                    reported: path,
                });
            }
            if let Some(sysroot) = &self.target_sysroot
                && !path.starts_with(sysroot)
            {
                return Err(LinkError::Target(format!(
                    "target C compiler `{}` resolved `{name}` outside the admitted AArch64 sysroot {}: {}; select an unwrapped AArch64-capable compiler with JAI_CLANG",
                    self.executable.display(),
                    sysroot.display(),
                    path.display()
                )));
            }
            Ok(path)
        })
        .map_err(|error| match error {
            LinkError::Spawn { tool, message } if self.target_sysroot.is_none() => {
                LinkError::HostCompilerSpawn {
                    tool,
                    command: command_string(&self.executable, &arguments),
                    message,
                }
            }
            other => other,
        })
    }

    fn record(&self, name: &str, path: PathBuf) -> Result<PathBuf, LinkError> {
        let mut resolved = RESOLVED.lock().expect("compiler files");
        if let Some(directory) = path.parent() {
            for sibling in COMPILER_FILE_FAMILIES
                .iter()
                .filter(|family| family.contains(&name))
                .flat_map(|family| family.iter())
            {
                let candidate = directory.join(sibling);
                if crate::path_is_file(&candidate)? {
                    resolved
                        .entry((self.clone(), (*sibling).to_owned()))
                        .or_insert(candidate);
                }
            }
        }
        resolved.insert((self.clone(), name.to_owned()), path.clone());
        Ok(path)
    }
}

/// Files found together: glibc keeps its start files and `libc.so` in one
/// directory, and GCC keeps `libgcc_eh.a` beside `libgcc.a`.
const COMPILER_FILE_FAMILIES: &[&[&str]] = &[
    &[
        "crt1.o", "Scrt1.o", "rcrt1.o", "crti.o", "crtn.o", "libc.so",
    ],
    &["libgcc.a", "libgcc_eh.a"],
];

/// The directory holding the host C library, where named system libraries are
/// found when no explicit search path was supplied.
pub fn system_library_directory() -> Result<PathBuf, LinkError> {
    system_library_directory_with_control(LinkControl::default())
}

pub fn system_library_directory_with_control(
    mut control: LinkControl<'_>,
) -> Result<PathBuf, LinkError> {
    TargetCInputs::for_target(&FrozenTarget::of(Target::HOST), None, &mut control)?
        .system_library_directory(control)
}

// Driver queries are one line; spaces are part of the filename. On Unix
// filenames need not be UTF-8. Never substitute a different path on Windows.
fn compiler_output(mut bytes: Vec<u8>) -> Result<OsString, LinkError> {
    if bytes.last() == Some(&b'\n') {
        bytes.pop();
        if cfg!(windows) && bytes.last() == Some(&b'\r') {
            bytes.pop();
        }
    }
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStringExt;
        Ok(OsString::from_vec(bytes))
    }
    #[cfg(not(unix))]
    String::from_utf8(bytes)
        .map(OsString::from)
        .map_err(|error| {
            LinkError::Target(format!("C compiler query returned invalid UTF-8: {error}"))
        })
}

fn configured_native_compiler() -> PathBuf {
    std::env::var_os("CC")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("cc"))
}

#[cfg(test)]
mod tests {
    #[cfg(target_os = "linux")]
    use std::os::unix::fs::PermissionsExt;
    #[cfg(target_os = "linux")]
    use std::process::Command;

    use super::*;

    #[cfg(target_os = "linux")]
    #[test]
    fn host_compiler_spawn_error() {
        let root = jai_test_support::TestRoot::new("missing-host-compiler");
        let driver = CompilerInvocation {
            executable: root.join("configured cc"),
            arguments: Vec::new(),
            target_sysroot: None,
        };
        let error = driver.query("libc.so", LinkControl::default()).unwrap_err();
        assert!(matches!(error, LinkError::HostCompilerSpawn { .. }));
        let message = error.message();
        for detail in [
            driver.executable.to_str().unwrap(),
            "host C compiler",
            "os error 2",
            "build-essential",
            "gcc on Fedora and Arch",
            "set `CC`",
        ] {
            assert!(message.contains(detail), "{message}");
        }

        // The same executable used as a linker is not a host compiler probe.
        let linker = crate::invocation::invoke_captured_tool(
            &driver.executable,
            &[],
            LinkControl::default(),
            |_| Ok(()),
        )
        .unwrap_err();
        assert!(matches!(linker, LinkError::Spawn { .. }));
        assert!(!linker.message().contains("build-essential"));
    }

    #[cfg(target_os = "linux")]
    #[test]
    #[ignore = "invoked by the configured-CC boundary controls"]
    fn configured_lookup_helper() {
        let mode = std::env::var("JAI_CC_CONTROL_MODE").unwrap();
        if mode == "hosted" {
            let cc = std::env::var_os("CC").unwrap();
            let mut plan = crate::LinkPlan::new(
                crate::OutputKind::Executable,
                "out",
                FrozenTarget::of(Target::HOST),
            );
            plan.objects.push("main.o".into());
            plan.startup = Some(crate::StartupPlan::c_runtime());
            let linker = crate::LldLinker::new("/bin/sh");
            for (file, package) in [
                ("libgcc.a", "GCC"),
                ("libgcc_eh.a", "GCC"),
                ("crt1.o", "glibc"),
            ] {
                // A project file must not satisfy the driver's negative answer.
                std::fs::File::create_new(file).unwrap();
                let message = linker.link(&plan).unwrap_err().message();
                for detail in [
                    cc.to_str().unwrap(),
                    &format!("-print-file-name={file}"),
                    package,
                    "CC",
                ] {
                    assert!(message.contains(detail), "{message}");
                }
                std::fs::rename(file, Path::new("system").join(file)).unwrap();
            }
            return;
        }
        let files = crate::FileCustody::default();
        let (canceller, mut cancellation) = crate::link_cancellation();
        let mut events = Vec::new();
        let mut observer = |event| {
            events.push(event);
            Ok(())
        };
        let result = system_library_directory_with_control(LinkControl {
            cancellation: Some(&mut cancellation),
            observer: Some(&mut observer),
            files: files.clone(),
        });
        if mode == "failure" {
            let error = result.unwrap_err();
            assert!(
                error
                    .message()
                    .contains("exited with status 17 while locating `libc.so`")
            );
            assert!(
                matches!(error.primary(), LinkError::HostCompilerFailed { stderr, .. } if stderr == "lookup-producer-43")
            );
        } else if mode == "missing" {
            let message = result.unwrap_err().message();
            for detail in ["configured cc", "-print-file-name=libc.so", "glibc", "CC"] {
                assert!(message.contains(detail), "{message}");
            }
        } else {
            let expected = PathBuf::from(std::env::var_os("JAI_CC_EXPECTED_DIRECTORY").unwrap());
            let path = result.unwrap();
            assert_eq!(path, expected);
            canceller.cancel().unwrap();
            let error = system_library_directory_with_control(LinkControl {
                cancellation: Some(&mut cancellation),
                observer: Some(&mut observer),
                files: files.clone(),
            })
            .unwrap_err();
            assert!(matches!(error.primary(), LinkError::Cancelled));
        }
        drop(observer);
        assert_eq!(events.len(), 2);
        assert!(!files.is_unknown());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn configured_cc_uses_capture_status_null_stdin_and_controlled_cache_admission() {
        let root = jai_test_support::TestRoot::new("configured-cc-captured-tool");
        let library = root.join("libc.so");
        std::fs::write(&library, b"test-owned-lookup-path-31").unwrap();
        let cc = root.join("configured cc");
        for mode in ["lookup", "failure", "missing", "hosted"] {
            let body = if mode == "hosted" {
                std::fs::create_dir(root.join("system")).unwrap();
                std::fs::write(root.join("system/libc.so"), "").unwrap();
                std::fs::write(root.join("main.o"), "").unwrap();
                r#"#!/bin/sh
file=${1#-print-file-name=}
if [ -f "system/$file" ]; then echo "$PWD/system/$file"; else echo "$file"; fi
"#
                .to_owned()
            } else if mode == "missing" {
                // GCC and Clang echo the requested name on a miss, even when
                // a file of that name happens to exist in the project.
                "#!/bin/sh\necho libc.so\n".to_owned()
            } else if mode == "failure" {
                "#!/bin/sh\nif IFS= read -r value; then exit 91; fi\nprintf lookup-producer-43 >&2\nexit 17\n".to_owned()
            } else {
                format!(
                    "#!/bin/sh\nif IFS= read -r value; then exit 91; fi\nprintf '%s\\n' '{}'\n",
                    library.display()
                )
            };
            std::fs::write(&cc, body).unwrap();
            std::fs::set_permissions(&cc, std::fs::Permissions::from_mode(0o755)).unwrap();
            let output = Command::new(std::env::current_exe().unwrap())
                .args([
                    "--ignored",
                    "--exact",
                    "c_toolchain::tests::configured_lookup_helper",
                ])
                .current_dir(root.path())
                .env("CC", &cc)
                .env("JAI_CC_CONTROL_MODE", mode)
                .env(
                    "JAI_LINK_OUTPUT_BYTES",
                    if mode == "lookup" { "1" } else { "1024" },
                )
                .env("JAI_CC_EXPECTED_DIRECTORY", root.path())
                .output()
                .unwrap();
            assert!(
                output.status.success(),
                "{}{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(
                String::from_utf8_lossy(&output.stdout).contains("1 passed"),
                "lookup helper did not execute"
            );
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn host_queries_overlap_without_changing_failure_priority_or_serial_admission() {
        let root = jai_test_support::TestRoot::new("cc-ordered-probes");
        rustix::fs::mkfifoat(
            rustix::fs::CWD,
            root.join("ready"),
            rustix::fs::Mode::RUSR | rustix::fs::Mode::WUSR,
        )
        .unwrap();
        let executable = root.join("configured cc");
        // Waiting for the other query via FIFO proves overlap, not just launch
        // order. Bound both ends so a serial regression fails instead of hanging.
        std::fs::write(
            &executable,
            r#"#!/bin/sh
cd "${0%/*}" || exit 1
[ "$#" = 1 ] || exit 2
printf '%s\n' "$1" >> requests
case "$1" in
    -print-file-name=libc.so)
        if [ -f serial ]; then printf serial >&2; else timeout --foreground 5 cat ready >&2; fi
        exit 43 ;;
    -print-file-name=libgcc.a)
        timeout --foreground 5 sh -c 'printf overlap > ready'
        printf gcc >&2
        exit 45 ;;
esac
exit 3
"#,
        )
        .unwrap();
        std::fs::set_permissions(&executable, std::fs::Permissions::from_mode(0o755)).unwrap();
        let inputs = TargetCInputs(CInputSource::Driver(CompilerInvocation {
            executable,
            arguments: vec![],
            target_sysroot: None,
        }));
        let two = jai_base::WorkerCap::limited(std::num::NonZeroUsize::new(2).unwrap());
        let lookup = |named, jobs, mut control| {
            let error = inputs
                .runtime_directories(named, jobs, &mut control)
                .unwrap_err();
            let LinkError::HostCompilerFailed { stderr, .. } = error.primary() else {
                panic!("{error:?}")
            };
            stderr.clone()
        };
        assert_eq!(lookup(true, two, LinkControl::default()), "overlap");
        assert_eq!(lookup(false, two, LinkControl::default()), "gcc");

        std::fs::write(root.join("serial"), "").unwrap();
        std::fs::write(root.join("requests"), "").unwrap();
        assert_eq!(
            lookup(true, jai_base::WorkerCap::single(), LinkControl::default()),
            "serial"
        );
        let (_, mut cancellation) = crate::link_cancellation();
        assert_eq!(
            lookup(true, two, LinkControl {
                cancellation: Some(&mut cancellation),
                ..LinkControl::default()
            }),
            "serial"
        );
        assert_eq!(
            std::fs::read_to_string(root.join("requests")).unwrap(),
            "-print-file-name=libc.so\n-print-file-name=libc.so\n"
        );
    }

    #[test]
    fn aarch64_sysroot_provides_crt_and_ordered_library_directories_without_a_driver() {
        let root = jai_test_support::TestRoot::new("direct-aarch64-c-inputs");
        let sysroot = sdk_layout(root.path().to_owned());
        std::fs::create_dir_all(&sysroot.libc_directory).unwrap();
        std::fs::create_dir_all(&sysroot.gcc_directory).unwrap();
        let libc = sysroot.libc_directory.clone();
        let gcc = sysroot.gcc_directory.clone();
        let inputs = TargetCInputs(CInputSource::Sysroot(Aarch64CInputs {
            sysroot,
            triple: crate::AARCH64_LINUX_TRIPLE.to_owned(),
            clang: None,
        }));
        for (dir, names) in [
            (
                &libc,
                &["crt1.o", "crti.o", "crtn.o", "libc.so", "libgcc.a"][..],
            ),
            (&gcc, &[
                "crtbeginS.o",
                "crtendS.o",
                "libgcc.a",
                "libgcc_eh.a",
            ]),
        ] {
            for name in names {
                std::fs::write(dir.join(name), b"fixture").unwrap();
                assert_eq!(
                    inputs.file(name, LinkControl::default()).unwrap(),
                    dir.join(name)
                );
            }
        }
        assert_eq!(inputs.target_sysroot(), Some(root.path()));
        assert_eq!(
            inputs
                .runtime_directories(
                    false,
                    jai_base::WorkerCap::HostDefault,
                    &mut LinkControl::default()
                )
                .unwrap(),
            [gcc.clone(), libc.clone()]
        );
        let error = inputs.file("Scrt1.o", LinkControl::default()).unwrap_err();
        assert_eq!(
            error.message(),
            format!(
                "AArch64 sysroot is missing `Scrt1.o`; searched {} and {}",
                gcc.join("Scrt1.o").display(),
                libc.join("Scrt1.o").display(),
            )
        );
    }

    fn sdk_layout(root: PathBuf) -> Aarch64Sysroot {
        Aarch64Sysroot {
            libc_directory: root.join("lib"),
            gcc_directory: root.join("usr/lib/gcc/aarch64-unknown-linux-gnu/16.2.0"),
            root,
        }
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn target_compiler_queries_keep_triple_and_sysroot_in_cache_identity() {
        let root = jai_test_support::TestRoot::new("target-c-compiler-query-identity");
        let target_sysroot = root.join("target-sysroot");
        std::fs::create_dir_all(target_sysroot.join("compiler-only")).unwrap();
        let target_file = target_sysroot.join("compiler-only/libgcc.a");
        let host_file = root.join("host-libgcc.a");
        std::fs::write(&target_file, b"target-aarch64-runtime-11").unwrap();
        std::fs::write(&host_file, b"host-x86-runtime-17").unwrap();
        let log = root.join("compiler-queries.txt");
        let compiler = root.join("target-clang");
        std::fs::write(
            &compiler,
            format!(
                "#!/bin/sh\nis_target=0\nsysroot=\ngcc_toolchain=\nfor argument do\n  case \"$argument\" in\n    --target=aarch64-unknown-linux-gnu) is_target=1 ;;\n    --sysroot=*) sysroot=${{argument#--sysroot=}} ;;\n    --gcc-toolchain=*) gcc_toolchain=${{argument#--gcc-toolchain=}} ;;\n  esac\ndone\nprintf '%s|%s|%s\\n' \"$is_target\" \"$sysroot\" \"$gcc_toolchain\" >> \"$JAI_CC_QUERY_LOG\"\nif [ \"$is_target\" = 1 ]; then printf '%s\\n' '{}'; else printf '%s\\n' '{}'; fi\n",
                target_file.display(),
                host_file.display()
            ),
        )
        .unwrap();
        std::fs::set_permissions(&compiler, std::fs::Permissions::from_mode(0o755)).unwrap();
        let output = Command::new(std::env::current_exe().unwrap())
            .args([
                "--ignored",
                "--exact",
                "c_toolchain::tests::target_compiler_query_helper",
            ])
            .env("CC", &compiler)
            .env("JAI_CLANG", &compiler)
            .env("JAI_CC_QUERY_LOG", &log)
            .env("JAI_CC_TARGET_FILE", &target_file)
            .env("JAI_CC_HOST_FILE", &host_file)
            .env("JAI_CC_TARGET_SYSROOT", &target_sysroot)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "stdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            String::from_utf8_lossy(&output.stdout).contains("1 passed"),
            "query control did not execute"
        );
        assert_eq!(
            std::fs::read_to_string(log).unwrap(),
            format!(
                "1|{}|{}/usr\n0||\n",
                target_sysroot.display(),
                target_sysroot.display()
            )
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    #[ignore = "invoked by the target C-toolchain query control"]
    fn target_compiler_query_helper() {
        let target = std::env::var_os("JAI_CC_TARGET_FILE").unwrap();
        let host = std::env::var_os("JAI_CC_HOST_FILE").unwrap();
        let sysroot = PathBuf::from(std::env::var_os("JAI_CC_TARGET_SYSROOT").unwrap());
        let target_compiler = TargetCInputs(CInputSource::Sysroot(Aarch64CInputs {
            sysroot: sdk_layout(sysroot),
            triple: crate::AARCH64_LINUX_TRIPLE.to_owned(),
            clang: std::env::var_os("JAI_CLANG"),
        }));
        let compiler = TargetCInputs::for_target(
            &FrozenTarget::of(Target::HOST),
            None,
            &mut LinkControl::default(),
        )
        .unwrap();
        assert_eq!(
            target_compiler
                .file("libgcc.a", LinkControl::default())
                .unwrap(),
            PathBuf::from(target)
        );
        assert_eq!(
            compiler.file("libgcc.a", LinkControl::default()).unwrap(),
            PathBuf::from(host)
        );
    }
}
