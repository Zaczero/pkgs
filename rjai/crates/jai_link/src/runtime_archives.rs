//! Which of the compiler's own archives a link needs, decided by the
//! symbols its objects leave undefined, and where each archive is found.

mod debug;
mod index;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use index::runtime_archive_identity;
use jai_base::DistributionLayout;
use jai_module_libraries::{RuntimeArchiveNames, RuntimeReceipt};
use jai_semantic_model::{Target, TargetDelivery, TripleEnv};

use crate::{LinkError, LinkPlan, OutputKind};

/// Compiler-owned archives in link order and their system libraries.
#[derive(Debug, Default)]
pub struct RuntimeLinkInputs {
    pub archives: Vec<PathBuf>,
    pub libraries: Vec<String>,
    /// Only this slot is the Rust runtime. Its hosted functions require the shared C library.
    pub(crate) rust_archive: Option<usize>,
    pub(crate) aarch64_environment: Option<crate::Aarch64Environment>,
}

impl RuntimeLinkInputs {
    pub(crate) fn links_shared_libc(&self) -> bool {
        self.rust_archive.is_some()
    }

    /// Prepare a private LLD input. Cargo products, installed archives and
    /// paths published to external linkers always remain unchanged.
    pub(crate) fn prepare_debug_runtime(
        &mut self,
        output: &Path,
        files: crate::FileCustody,
    ) -> Result<Option<crate::invocation::LinkInputArchive>, LinkError> {
        let Some(index) = self.rust_archive else {
            return Ok(None);
        };
        let archive = &mut self.archives[index];
        let mut bytes =
            std::fs::read(&*archive).map_err(|error| LinkError::RuntimeArchiveRead {
                archive: archive.clone(),
                kind: error.kind(),
                raw_os_error: error.raw_os_error(),
                message: error.to_string(),
            })?;
        if debug::associate_builtins(&mut bytes)? == 0 {
            return Ok(None);
        }
        let input = crate::invocation::write_generated_archive(output, archive, &bytes, files)?;
        *archive = input.file.path().to_owned();
        Ok(Some(input))
    }
}

/// Additional logical libraries for the hosted runtime. The platform planner
/// already owns libc, MSVC CRT + kernel32/bcrypt, or Darwin's libSystem.
fn runtime_libraries(target: Target) -> &'static [&'static str] {
    match target {
        Target::LinuxX64 | Target::LinuxArm64 => &["m", "dl", "pthread"],
        Target::WindowsX64 | Target::WindowsArm64 => &["psapi", "shell32", "user32", "advapi32"],
        Target::MacosX64 | Target::MacosArm64 | Target::Wasm64 => &[],
    }
}

/// Cargo artifact directory and receipt key, not the user-selected LLVM
/// spelling (which can include aliases and a macOS deployment version).
fn runtime_triple(target: Target) -> &'static str {
    match target {
        Target::MacosX64 => "x86_64-apple-darwin",
        Target::MacosArm64 => "aarch64-apple-darwin",
        _ => target.default_triple(),
    }
}

/// The archives of a compiler that Cargo built, at the exact paths Cargo
/// produced them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DevelopmentArchives {
    pub runtime: PathBuf,
    /// The producer identity `runtime` must export before it is linked.
    pub runtime_identity: jai_runtime_abi::RuntimeIdentity,
    pub foreign_support: PathBuf,
    pub i128_builtins: PathBuf,
}

/// The one owner of the compiler archives selected for a link.
#[derive(Clone, Debug, PartialEq, Eq)]
struct ArchiveSource {
    layout: DistributionLayout,
    runtime: PathBuf,
    source_identity: &'static str,
    runtime_identity: Option<String>,
    foreign_support: PathBuf,
    i128_builtins: PathBuf,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct RuntimeArchives {
    source: Option<ArchiveSource>,
}

impl RuntimeArchives {
    pub(crate) fn installed(directory: PathBuf, source_identity: &'static str) -> Self {
        let names = RuntimeArchiveNames::for_target(runtime_triple(Target::HOST));
        Self::staged(
            &directory,
            DistributionLayout::Installed,
            names,
            source_identity,
            None,
        )
    }

    fn staged(
        directory: &Path,
        layout: DistributionLayout,
        names: RuntimeArchiveNames,
        source_identity: &'static str,
        runtime_identity: Option<String>,
    ) -> Self {
        Self {
            source: Some(ArchiveSource {
                layout,
                runtime: directory.join(names.runtime),
                source_identity,
                runtime_identity,
                foreign_support: directory.join(names.foreign_support),
                i128_builtins: directory.join(names.i128_builtins),
            }),
        }
    }

    pub(crate) fn set_development(&mut self, archives: DevelopmentArchives) {
        self.source = Some(ArchiveSource {
            layout: DistributionLayout::Development,
            runtime: archives.runtime,
            source_identity: archives.runtime_identity.source,
            runtime_identity: Some(archives.runtime_identity.archive.to_owned()),
            foreign_support: archives.foreign_support,
            i128_builtins: archives.i128_builtins,
        });
    }

    pub(crate) fn prepare(
        &self,
        plan: &LinkPlan,
        distribution: Option<&jai_base::CompilerDistribution>,
    ) -> Result<RuntimeLinkInputs, LinkError> {
        // Object and non-link outputs leave unresolved dependencies to their
        // downstream consumer; only final images consume runtime receipts.
        if !matches!(
            plan.output_kind,
            OutputKind::Executable
                | OutputKind::PositionIndependentExecutable
                | OutputKind::SharedLibrary
        ) {
            return Ok(RuntimeLinkInputs::default());
        }
        let target = plan.target.physical();
        let undefined = &runtime_references(plan);
        let supported = match (target, plan.target.triple().environment()) {
            (Target::LinuxX64 | Target::LinuxArm64, TripleEnv::Gnu) => true,
            (Target::WindowsX64 | Target::WindowsArm64, TripleEnv::Msvc)
            | (Target::MacosX64 | Target::MacosArm64, TripleEnv::Darwin) => {
                plan.target.delivery() == TargetDelivery::Hosted
            },
            _ => false,
        };
        if supported && target == Target::HOST {
            return self.inputs(target, undefined);
        }
        // A freestanding link or an object with no mandatory references must
        // not require a cross environment, or probe a host archive instead.
        let Some(kind) = required_archive(undefined, target) else {
            return Ok(RuntimeLinkInputs::default());
        };
        if !supported {
            return Err(LinkError::MissingTargetArchive { target, kind });
        }
        // Even a C-only link must use the compiler's staged source set.
        // The selected Rust archive is independently checked in inputs().
        let compiler_source = |actual: &str, path: &Path, layout| {
            let expected = self
                .source
                .as_ref()
                .map(|owner| owner.source_identity)
                .ok_or(LinkError::MissingTargetArchive { target, kind })?;
            if actual != expected {
                return Err(LinkError::RuntimeSourceIdentity {
                    archive: path.to_owned(),
                    expected: expected.to_owned(),
                    actual: Some(actual.to_owned()),
                    target,
                    layout,
                });
            }
            Ok(expected)
        };
        if target == Target::LinuxArm64 {
            let Some(distribution) = distribution else {
                return Err(LinkError::TargetRuntimeEnvironment(
                    crate::RuntimeEnvironmentError::Missing {
                        directory: PathBuf::from(
                            "target/aarch64-environment/aarch64-unknown-linux-gnu",
                        ),
                        distribution_root: PathBuf::from("."),
                        layout: DistributionLayout::Development,
                        message: "compiler distribution is unavailable".into(),
                    },
                ));
            };
            let environment = crate::Aarch64Environment::resolve_for_link(distribution)
                .map_err(LinkError::TargetRuntimeEnvironment)?;
            let runtime = &environment.runtime;
            let archives = Self {
                source: Some(ArchiveSource {
                    layout: environment.layout,
                    runtime: runtime.runtime.clone(),
                    source_identity: compiler_source(
                        &runtime.runtime_source_identity,
                        &environment.target_directory.join("runtime.receipt"),
                        environment.layout,
                    )?,
                    runtime_identity: Some(runtime.runtime_identity.clone()),
                    foreign_support: runtime.foreign_support.clone(),
                    i128_builtins: runtime.i128_builtins.clone(),
                }),
            };
            let mut inputs = archives.inputs(target, undefined)?;
            inputs.aarch64_environment = Some(environment);
            return Ok(inputs);
        }
        let distribution = distribution.ok_or(LinkError::MissingTargetArchive { target, kind })?;
        let triple = runtime_triple(target);
        let directory = distribution
            .archive_directory()
            .unwrap_or_else(|| distribution.root().join("target"))
            .join(triple);
        let path = directory.join("runtime.receipt");
        let bytes = std::fs::read(&path).map_err(|error| LinkError::Driver {
            operation: "read target runtime receipt",
            message: if error.kind() == std::io::ErrorKind::NotFound {
                format!(
                    "{}: {error}; {}",
                    path.display(),
                    runtime_setup(target, distribution.layout())
                )
            } else {
                format!("{}: {error}", path.display())
            },
        })?;
        let receipt = RuntimeReceipt::parse(&bytes, triple).map_err(|error| {
            LinkError::Target(format!(
                "invalid runtime receipt {}: {error}; {}",
                path.display(),
                runtime_setup(target, distribution.layout())
            ))
        })?;
        Self::staged(
            &directory,
            distribution.layout(),
            receipt.names,
            compiler_source(
                &receipt.runtime_source_identity,
                &path,
                distribution.layout(),
            )?,
            Some(receipt.runtime_identity),
        )
        .inputs(target, undefined)
    }

    fn inputs(
        &self,
        target: Target,
        undefined: &BTreeSet<String>,
    ) -> Result<RuntimeLinkInputs, LinkError> {
        let source = self.source.as_ref();
        let required = |kind: &'static str, select: fn(&ArchiveSource) -> &PathBuf| {
            let candidate = source.map(|source| (source, select(source)));
            if let Some((source, path)) = candidate
                && crate::path_is_file(path)?
            {
                return Ok((source, path.clone()));
            }
            Err(LinkError::MissingArchive {
                kind,
                searched: candidate
                    .into_iter()
                    .map(|(_, path)| path.clone())
                    .collect(),
                layout: source.map(|archives| archives.layout),
            })
        };
        let mut inputs = RuntimeLinkInputs::default();
        // The writer and Windows argument adapter are separate C members;
        // neither requires the Rust runtime.
        let foreign = source.map(|archives| &archives.foreign_support);
        if foreign_support_referenced(undefined) {
            let (_, path) = required("foreign-support", |source| &source.foreign_support)?;
            inputs.archives.push(path);
        } else if !undefined.is_empty()
            && let Some(path) = foreign
            && crate::path_is_file(path)?
            && let Some(symbols) = archive_defined_symbols(path)
            && !symbols.is_disjoint(undefined)
        {
            inputs.archives.push(path.clone());
        }
        if runtime_referenced(undefined) {
            let (source, archive) = required("runtime", |source| &source.runtime)?;
            let actual = runtime_archive_identity(&archive, target)?;
            if let Some(expected) = &source.runtime_identity
                && actual.archive.as_ref() != Some(expected)
            {
                return Err(LinkError::RuntimeArchiveIdentity {
                    archive,
                    expected: expected.clone(),
                    actual: actual.archive,
                });
            }
            if actual.source.as_deref() != Some(source.source_identity) {
                return Err(LinkError::RuntimeSourceIdentity {
                    archive,
                    expected: source.source_identity.to_owned(),
                    actual: actual.source,
                    target,
                    layout: source.layout,
                });
            }
            inputs.rust_archive = Some(inputs.archives.len());
            inputs.archives.push(archive);
            inputs.libraries.extend(
                runtime_libraries(target)
                    .iter()
                    .map(|name| (*name).to_owned()),
            );
        }
        if i128_builtins_referenced(undefined) {
            let (_, path) = required("i128-builtins", |source| &source.i128_builtins)?;
            inputs.archives.push(path);
        }
        Ok(inputs)
    }
}

pub(crate) fn runtime_setup(target: Target, layout: DistributionLayout) -> String {
    if target == Target::HOST {
        return match layout {
            DistributionLayout::Installed => {
                "reinstall the compiler with its matching runtime".into()
            },
            DistributionLayout::Development => {
                "rebuild the compiler and its runtime together".into()
            },
        };
    }
    if target == Target::LinuxArm64 {
        return match layout {
            DistributionLayout::Installed => {
                "reinstall the compiler with its matching AArch64 runtime".into()
            },
            DistributionLayout::Development => {
                "rerun tools/setup-aarch64.sh or `python3 tools/setup_source.py --aarch64`".into()
            },
        };
    }
    let prefix = match layout {
        DistributionLayout::Installed => " --prefix <compiler-prefix>",
        DistributionLayout::Development => "",
    };
    let python = if cfg!(windows) { "python" } else { "python3" };
    format!(
        "move any existing runtime archives and runtime.receipt aside, then run `{python} tools/install_cross_runtime.py {}{prefix}` from the compiler's sources",
        runtime_triple(target)
    )
}

/// Native archives respond to any undefined reference. Wasm embeds its runtime,
/// so definitions in sibling objects can satisfy those references. An unreadable
/// input is left to the linker's normal diagnostic in either case.
fn runtime_references(plan: &LinkPlan) -> BTreeSet<String> {
    use object::{Object, ObjectSymbol};
    let resolve_definitions = plan.target.physical() == Target::Wasm64;
    let mut undefined = BTreeSet::new();
    let mut defined = BTreeSet::new();
    let objects = plan
        .startup
        .iter()
        .flat_map(|startup| startup.objects.iter())
        .chain(plan.objects.iter());
    for path in objects {
        let Ok(bytes) = std::fs::read(path) else {
            continue;
        };
        let Ok(file) = object::File::parse(bytes.as_slice()) else {
            continue;
        };
        for symbol in file.symbols() {
            let references = if symbol.is_undefined() {
                &mut undefined
            } else if resolve_definitions && (symbol.is_global() || symbol.is_weak()) {
                &mut defined
            } else {
                continue;
            };
            if let Some(name) = source_symbol(file.format(), symbol.name().ok())
                && !name.is_empty()
            {
                references.insert(name.to_owned());
            }
        }
    }
    if resolve_definitions {
        undefined.retain(|name| !defined.contains(name));
    }
    undefined
}

/// First mandatory archive in diagnostic order, before resolving a target environment.
fn required_archive(symbols: &BTreeSet<String>, target: Target) -> Option<&'static str> {
    if foreign_support_referenced(symbols) {
        return Some("foreign-support");
    }
    // Wasm must supply all runtime hooks in-module, including context hooks.
    let runtime = if target == Target::Wasm64 {
        symbols.contains(jai_runtime_abi::WASM_MEMCMP_SYMBOL)
            || symbols
                .iter()
                .any(|symbol| symbol.starts_with("jai_runtime_"))
    } else {
        runtime_referenced(symbols)
    };
    if runtime {
        return Some("runtime");
    }
    i128_builtins_referenced(symbols).then_some("i128-builtins")
}

fn foreign_support_referenced(symbols: &BTreeSet<String>) -> bool {
    symbols.contains(jai_runtime_abi::WRITE_BYTES_SYMBOL)
        || symbols.contains(jai_runtime_abi::WINDOWS_MAIN_SYMBOL)
}

fn runtime_referenced(symbols: &BTreeSet<String>) -> bool {
    symbols.iter().any(|symbol| {
        symbol.starts_with("jai_runtime_")
            && symbol != jai_runtime_abi::WINDOWS_MAIN_SYMBOL
            && !jai_runtime_abi::STARTUP_CONTEXT_SYMBOLS.contains(&symbol.as_str())
    })
}

fn archive_defined_symbols(archive: &Path) -> Option<BTreeSet<String>> {
    use object::{Object, ObjectSymbol};

    let bytes = std::fs::read(archive).ok()?;
    let archive_file = object::read::archive::ArchiveFile::parse(bytes.as_slice()).ok()?;
    let mut defined = BTreeSet::new();
    for member in archive_file.members() {
        let member = member.ok()?;
        let contents = member.data(bytes.as_slice()).ok()?;
        let file = object::File::parse(contents).ok()?;
        defined.extend(
            file.symbols()
                .filter(|symbol| !symbol.is_undefined() && (symbol.is_global() || symbol.is_weak()))
                .filter_map(|symbol| source_symbol(file.format(), symbol.name().ok()))
                .map(str::to_owned),
        );
    }
    Some(defined)
}

// Mach-O prefixes external C symbols with exactly one underscore, including
// names which already start with underscores (e.g. __divti3).
fn source_symbol(format: object::BinaryFormat, name: Option<&str>) -> Option<&str> {
    match format {
        object::BinaryFormat::MachO => name?.strip_prefix('_'),
        _ => name,
    }
}

fn i128_builtins_referenced(symbols: &BTreeSet<String>) -> bool {
    const I128_BUILTIN_SYMBOLS: &[&str] = &["__divti3", "__udivti3", "__modti3", "__umodti3"];
    symbols
        .iter()
        .any(|symbol| I128_BUILTIN_SYMBOLS.contains(&symbol.as_str()))
}

#[cfg(test)]
mod tests {
    use super::*;

    // Use header-free C so Clang supplies the module triple (including the MSVC
    // version) for the requested target without needing its system headers.
    #[test]
    fn macho_runtime_symbols_and_index_use_exactly_one_linker_prefix() {
        use std::process::Command;
        let root = jai_test_support::TestRoot::new("macho-runtime-symbols");
        let source = root.join("runtime.c");
        let object = root.join("runtime.o");
        let archive = root.join("libruntime.a");
        let identity = "a".repeat(64);
        let target = Target::MacosX64;
        let mut plan = LinkPlan::new(
            OutputKind::Executable,
            root.join("app"),
            jai_semantic_model::FrozenTarget::of(target),
        );
        let definitions = format!(
            "char jai_runtime_archive_identity_{identity} = 1;\n\
            extern char __divti3;\n\
            char *ref = &__divti3;\n"
        );
        std::fs::write(&source, definitions).unwrap();
        assert!(
            Command::new(jai_test_support::require_cross_clang())
                .args(["-target", plan.target.codegen_triple(), "-c", "-o"])
                .arg(&object)
                .arg(source)
                .status()
                .unwrap()
                .success()
        );
        assert!(
            Command::new(jai_test_support::require_llvm_tool("llvm-ar"))
                .args(["--format=darwin", "rcs"])
                .arg(&archive)
                .arg(&object)
                .status()
                .unwrap()
                .success()
        );
        plan.objects.push(object);
        assert!(i128_builtins_referenced(&runtime_references(&plan)));
        assert!(
            archive_defined_symbols(&archive)
                .unwrap()
                .contains(&format!("jai_runtime_archive_identity_{identity}"))
        );
        assert_eq!(
            runtime_archive_identity(&archive, Target::LinuxX64)
                .unwrap()
                .archive,
            None
        );
        assert_eq!(
            runtime_archive_identity(&archive, target).unwrap().archive,
            Some(identity)
        );
        assert!(matches!(
            runtime_archive_identity(&archive, Target::MacosArm64),
            Err(LinkError::RuntimeArchiveRead {
                kind: std::io::ErrorKind::InvalidData,
                ..
            })
        ));
    }

    #[test]
    fn windows_entry_needs_only_foreign_support() {
        let symbols = BTreeSet::from([String::from("jai_runtime_windows_main")]);
        assert_eq!(
            required_archive(&symbols, Target::WindowsX64),
            Some("foreign-support")
        );
        assert!(!runtime_referenced(&symbols));
    }

    #[test]
    fn installed_runtime_selection_uses_the_target_receipt_not_the_host() {
        use std::fs;
        use std::process::Command;
        let root = jai_test_support::TestRoot::new("installed-target-receipt");
        fs::create_dir_all(root.join("bin")).unwrap();
        fs::create_dir_all(root.join("modules/Preload")).unwrap();
        fs::write(root.join("modules/Preload/module.jai"), b"").unwrap();
        let distribution = jai_base::CompilerDistribution::installed(root.path()).unwrap();
        let host = distribution.root().join("lib/jai");
        const SOURCE: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
        let archives = RuntimeArchives::installed(host.clone(), SOURCE);
        let identity = "a".repeat(64);
        let source = root.join("runtime.c");
        fs::write(
            &source,
            format!(
                "char jai_runtime_archive_identity_{identity} = 1;\n\
                char jai_runtime_source_identity_{SOURCE} = 1;\n\
                extern char jai_runtime_hosted_argc;\n\
                char *ref = &jai_runtime_hosted_argc;\n"
            ),
        )
        .unwrap();
        for (target, triple, format, libraries) in [
            (
                Target::WindowsX64,
                "x86_64-pc-windows-msvc",
                "coff",
                &["psapi", "shell32", "user32", "advapi32"][..],
            ),
            (
                Target::WindowsArm64,
                "aarch64-pc-windows-msvc",
                "coff",
                &["psapi", "shell32", "user32", "advapi32"][..],
            ),
            (Target::MacosX64, "x86_64-apple-darwin", "darwin", &[][..]),
            (
                Target::MacosArm64,
                "aarch64-apple-darwin",
                "darwin",
                &[][..],
            ),
            (
                Target::LinuxX64,
                "x86_64-unknown-linux-gnu",
                "gnu",
                &["m", "dl", "pthread"][..],
            ),
        ] {
            let directory = if target == Target::HOST {
                host.clone()
            } else {
                host.join(triple)
            };
            fs::create_dir_all(&directory).unwrap();
            let (runtime, foreign, builtins) = if format == "coff" {
                (
                    "jai_runtime.lib",
                    "jai_foreign_support.lib",
                    "jai_i128_builtins.lib",
                )
            } else {
                (
                    "libjai_runtime.a",
                    "libjai_foreign_support.a",
                    "libjai_i128_builtins.a",
                )
            };
            let archive = directory.join(runtime);
            let object = directory.join("runtime.o");
            let mut plan = LinkPlan::new(
                OutputKind::Executable,
                root.join("app"),
                jai_semantic_model::FrozenTarget::resolve(target, None, TargetDelivery::Hosted)
                    .unwrap(),
            );
            assert!(
                Command::new(jai_test_support::require_cross_clang())
                    .args(["-target", plan.target.codegen_triple(), "-c", "-o"])
                    .arg(&object)
                    .arg(&source)
                    .status()
                    .unwrap()
                    .success()
            );
            assert!(
                Command::new(jai_test_support::require_llvm_tool("llvm-ar"))
                    .arg(format!("--format={format}"))
                    .arg("rcs")
                    .arg(&archive)
                    .arg(&object)
                    .status()
                    .unwrap()
                    .success()
            );
            plan.objects.push(object);
            if target != Target::HOST {
                let receipt = directory.join("runtime.receipt");
                let missing = archives.prepare(&plan, Some(&distribution)).unwrap_err();
                assert!(
                    missing
                        .message()
                        .contains(&format!("tools/install_cross_runtime.py {triple} --prefix"))
                );
                let text = format!(
                    "target={triple}\n\
                     runtime_source_identity={SOURCE}\n\
                     runtime_archive_identity={identity}\nruntime={runtime}\n\
                     foreign_support={foreign}\ni128_builtins={builtins}\n"
                );
                fs::write(&receipt, text.replace(triple, "wrong-target")).unwrap();
                assert!(matches!(
                    archives.prepare(&plan, Some(&distribution)),
                    Err(LinkError::Target(_))
                ));
                fs::write(&receipt, text.replace(foreign, "../other.lib")).unwrap();
                assert!(matches!(
                    archives.prepare(&plan, Some(&distribution)),
                    Err(LinkError::Target(_))
                ));
                fs::write(&receipt, text.replace(identity.as_str(), &"b".repeat(64))).unwrap();
                assert!(matches!(archives.prepare(&plan, Some(&distribution)),
                    Err(LinkError::RuntimeArchiveIdentity { actual: Some(actual), .. }) if actual == identity));
                fs::write(&receipt, text).unwrap();
            }
            // The archive and receipt agree. A compiler from different runtime
            // sources still cannot consume them, even in an installed prefix.
            let stale = RuntimeArchives::installed(
                host.clone(),
                "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
            );
            let error = stale.prepare(&plan, Some(&distribution)).unwrap_err();
            assert!(
                matches!(&error, LinkError::RuntimeSourceIdentity { actual: Some(actual), .. } if actual == SOURCE)
            );
            if target != Target::HOST {
                assert!(
                    error
                        .message()
                        .contains(&format!("install_cross_runtime.py {triple}"))
                );
            }
            let inputs = archives.prepare(&plan, Some(&distribution)).unwrap();
            assert_eq!(inputs.archives, [archive]);
            assert!(
                inputs
                    .libraries
                    .iter()
                    .map(String::as_str)
                    .eq(libraries.iter().copied()),
                "{inputs:?}"
            );
            assert!(inputs.links_shared_libc());
        }
    }

    #[test]
    fn cross_c_only_links_check_the_set_without_a_rust_archive() {
        use std::fs;
        use std::process::Command;
        const SOURCE: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
        let root = jai_test_support::TestRoot::new("cross-c-runtime");
        fs::create_dir_all(root.join("bin")).unwrap();
        fs::create_dir_all(root.join("modules/Preload")).unwrap();
        fs::write(root.join("modules/Preload/module.jai"), b"").unwrap();
        let distribution = jai_base::CompilerDistribution::installed(root.path()).unwrap();
        let host = distribution.root().join("lib/jai");
        let archives = RuntimeArchives::installed(host.clone(), SOURCE);
        for target in [
            Target::LinuxArm64,
            Target::WindowsX64,
            Target::WindowsArm64,
            Target::LinuxX64,
        ] {
            if target == Target::HOST {
                continue;
            }
            let triple = runtime_triple(target);
            let directory = host.join(triple);
            fs::create_dir_all(&directory).unwrap();
            let names = RuntimeArchiveNames::for_target(triple);
            let receipt = directory.join("runtime.receipt");
            let mut text = format!(
                "target={triple}\nruntime_archive_identity={}\nruntime={}\nforeign_support={}\ni128_builtins={}\n",
                "a".repeat(64),
                names.runtime,
                names.foreign_support,
                names.i128_builtins
            );
            if target == Target::LinuxArm64 {
                text.push_str("source_hash_xxh3=0123456789abcdef\n");
            }
            let mut plan = LinkPlan::new(
                OutputKind::Executable,
                root.join("app"),
                jai_semantic_model::FrozenTarget::resolve(target, None, TargetDelivery::Hosted)
                    .unwrap(),
            );
            let object = directory.join("reference.o");
            let source = directory.join("reference.c");
            plan.objects.push(object.clone());
            for (symbol, selected) in [
                ("__jai_write_bytes", names.foreign_support),
                ("__udivti3", names.i128_builtins),
            ] {
                fs::write(
                    &source,
                    format!("extern char {symbol};\nchar *ref = &{symbol};\n"),
                )
                .unwrap();
                assert!(
                    Command::new(jai_test_support::require_cross_clang())
                        .args(["-target", plan.target.codegen_triple(), "-c", "-o"])
                        .arg(&object)
                        .arg(&source)
                        .status()
                        .unwrap()
                        .success()
                );
                let selected = directory.join(selected);
                fs::write(&selected, b"fixture").unwrap();
                let prepare = |identity: &str| {
                    fs::write(
                        &receipt,
                        format!("{text}runtime_source_identity={identity}\n"),
                    )
                    .unwrap();
                    archives.prepare(&plan, Some(&distribution))
                };
                assert!(
                    matches!(prepare(&"d".repeat(64)), Err(LinkError::RuntimeSourceIdentity { archive, .. }) if archive == receipt)
                );
                let inputs = prepare(SOURCE).unwrap();
                assert_eq!(inputs.archives, [selected]);
                assert!(inputs.libraries.is_empty());
                assert!(!inputs.links_shared_libc());
            }
        }
    }

    #[test]
    fn startup_context_is_exempt_only_on_native_targets() {
        let mut symbols = BTreeSet::from([String::from("jai_runtime_current_context")]);
        assert_eq!(required_archive(&symbols, Target::LinuxArm64), None);
        assert_eq!(required_archive(&symbols, Target::Wasm64), Some("runtime"));
        symbols.insert("jai_runtime_hosted_argc".into());
        assert_eq!(
            required_archive(&symbols, Target::LinuxArm64),
            Some("runtime")
        );
        symbols.insert("__jai_write_bytes".into());
        assert_eq!(
            required_archive(&symbols, Target::Wasm64),
            Some("foreign-support")
        );
    }

    #[test]
    fn mandatory_runtime_reports_missing_archive_with_or_without_owner() {
        let root = jai_test_support::TestRoot::new("missing-runtime-owner");
        let archives = RuntimeArchives::installed(root.path().to_owned(), "source");
        let names = RuntimeArchiveNames::for_target(runtime_triple(Target::HOST));
        let runtime = root.join(names.runtime);
        let undefined = BTreeSet::from([String::from("jai_runtime_hosted_argc")]);
        assert!(matches!(
            RuntimeArchives::default().inputs(Target::HOST, &undefined),
            Err(LinkError::MissingArchive { kind: "runtime", searched, layout: None })
                if searched.is_empty()
        ));
        assert!(matches!(
            archives.inputs(Target::HOST, &undefined),
            Err(LinkError::MissingArchive {
                kind: "runtime", searched, layout: Some(DistributionLayout::Installed)
            }) if searched == [runtime]
        ));
    }

    #[test]
    fn missing_archive_identity_preserves_the_os_error() {
        let root = jai_test_support::TestRoot::new("runtime-identity-missing");
        let archive = root.join("missing.a");
        let expected = std::fs::File::open(&archive).unwrap_err();
        assert!(matches!(
            runtime_archive_identity(&archive, Target::HOST),
            Err(LinkError::RuntimeArchiveRead {
                archive: actual,
                kind,
                raw_os_error,
                ..
            }) if actual == archive
                && kind == expected.kind()
                && raw_os_error == expected.raw_os_error()
        ));
    }
}
