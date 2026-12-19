//! Linker selection, library identities, and telemetry around the link step.

use super::*;

/// The runtime staticlib this compiler was built with, at the exact path Cargo
/// produced it.
pub const RUNTIME_ARCHIVE_PATH: &str = env!("CARGO_STATICLIB_FILE_JAI_RUNTIME_STATICLIB");

pub(super) fn native_linker(options: &NativeBuildOptions) -> jai_link::LldLinker {
    let development_archives = jai_link::DevelopmentArchives {
        runtime: PathBuf::from(RUNTIME_ARCHIVE_PATH),
        runtime_identity: jai_runtime::RUNTIME_IDENTITY,
        foreign_support: PathBuf::from(jai_runtime::FOREIGN_SUPPORT_ARCHIVE_PATH),
        i128_builtins: PathBuf::from(jai_runtime::I128_BUILTINS_ARCHIVE_PATH),
    };
    let path = std::env::var_os("PATH")
        .map(|value| std::env::split_paths(&value).collect::<Vec<_>>())
        .unwrap_or_default();
    let distribution = options
        .distribution()
        .cloned()
        .or_else(|| jai_base::CompilerDistribution::current().ok());
    let linker = jai_link::LldLinker::select_tools(
        distribution.as_ref(),
        options.linker.clone(),
        std::env::var_os("JAI_LLD"),
        std::env::var_os("JAI_LLVM_AR"),
        &path,
    )
    .with_jobs(
        options
            .codegen_jobs
            .map_or(jai_base::WorkerCap::HostDefault, |jobs| {
                jai_base::WorkerCap::limited(jobs.into())
            }),
    );
    match distribution.as_ref() {
        Some(distribution) => linker.with_distribution_archives(distribution, development_archives),
        None => linker.with_development_archives(development_archives),
    }
}

pub(super) fn append_resolved_library_request(
    plan: &mut jai_link::LinkPlan,
    identity: &jai_semantic_model::ResolvedLibraryRequest,
    provider_inputs: &std::sync::Arc<jai_module_libraries::ProviderInputs>,
) -> Result<(), NativeBuildError> {
    use jai_module_libraries::LibraryPathUse;
    use jai_semantic_model::LinkerLibraryIdentity;
    let target_abi = || {
        // MSVC providers are selected by CPU, not the vendor or win32/windows
        // spelling of an explicitly requested LLVM triple.
        let triple = if plan.target.triple().environment() == jai_semantic_model::TripleEnv::Msvc {
            plan.target.physical().default_triple()
        } else {
            plan.target.codegen_triple()
        };
        jai_module_libraries::ProviderAbi::from_target_triple(triple).map_err(|error| {
            NativeBuildError::link_message("module library target", error.to_string())
        })
    };
    match identity {
        jai_semantic_model::ResolvedLibraryRequest::Bundled(provider) => {
            let selected = provider_inputs
                .select(
                    *provider,
                    jai_module_libraries::ProviderUse::TargetLink(target_abi()?),
                )
                .map_err(|error| {
                    NativeBuildError::link_message("module library", error.to_string())
                })?;
            plan.archive_inputs
                .push(jai_link::ArchiveInput::Bundled(selected));
        },
        jai_semantic_model::ResolvedLibraryRequest::External(
            jai_semantic_model::LinkerLibraryIdentity::LogicalName(name),
        ) => {
            use jai_semantic_model::TargetOs;
            // MSVC does not add a lib prefix. Likewise the complete framework
            // bundle name, including any leading `lib`, identifies the image.
            let os = plan.target.semantic().os();
            if os == TargetOs::Windows || (os == TargetOs::Macos && name.ends_with(".framework")) {
                plan.libraries.push(name.clone());
            } else if let Some(name) = normalize_link_library_name(name) {
                plan.libraries.push(name);
            }
        },
        jai_semantic_model::ResolvedLibraryRequest::External(
            jai_semantic_model::LinkerLibraryIdentity::SystemFilename(name),
        ) => {
            plan.libraries.push(format!(":{name}"));
        },
        jai_semantic_model::ResolvedLibraryRequest::External(
            request @ (LinkerLibraryIdentity::Path(path)
            | LinkerLibraryIdentity::PreferArchive(path)
            | LinkerLibraryIdentity::ImportLibrary(path)),
        ) => {
            let archive = jai_module_libraries::resolve_library_path(
                path,
                if matches!(request, LinkerLibraryIdentity::ImportLibrary(_)) {
                    LibraryPathUse::ImportLibrary
                } else if matches!(request, LinkerLibraryIdentity::PreferArchive(_)) {
                    LibraryPathUse::PreferArchive(target_abi()?)
                } else {
                    LibraryPathUse::NativeLink(target_abi()?)
                },
            )
            .map_err(|error| {
                NativeBuildError::link(jai_link::LinkError::Target(error.to_string()))
            })?;
            plan.archive_inputs
                .push(jai_link::ArchiveInput::External(archive));
        },
    }
    Ok(())
}

pub(super) fn normalize_link_library_name(name: &str) -> Option<String> {
    let name = name.trim();
    if name.is_empty() {
        return None;
    }
    if name.starts_with('-') {
        return None;
    }
    let path = Path::new(name);
    let filename = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or(name);
    if filename.ends_with(".a")
        || filename.ends_with(".lib")
        || filename.ends_with(".dylib")
        || filename.ends_with(".dll")
        || filename.ends_with(".so")
        || filename.contains(".so.")
    {
        return None;
    }
    let name = filename.strip_prefix("lib").unwrap_or(filename);
    (!name.is_empty()).then(|| name.to_owned())
}

fn link_input_bytes(plan: &jai_link::LinkPlan) -> Option<u64> {
    let paths = plan
        .objects
        .iter()
        .map(PathBuf::as_path)
        .chain(
            plan.startup
                .iter()
                .flat_map(|startup| startup.objects.iter().map(PathBuf::as_path)),
        )
        .chain(plan.archive_inputs.iter().map(jai_link::ArchiveInput::path));
    let mut total = 0u64;
    for path in paths {
        total = total.checked_add(file_size(path)?)?;
    }
    Some(total)
}

pub(super) fn link_with_telemetry(
    prepared: jai_link::PreparedLink<'_>,
    telemetry: Option<&jai_telemetry::TelemetryHandle>,
    mut control: NativeBuildControl<'_>,
) -> Result<jai_link::LinkedArtifact, jai_link::LinkError> {
    jai_base::BuildCounters::with_current_phase(jai_base::BuildPhase::Link, || {
        jai_base::BuildCounters::add_current(jai_base::BuildCounter::LinkPhases, 1);
    });
    let plan = prepared.plan();
    let executable = prepared.executable();
    let process = telemetry.map(|telemetry| telemetry.begin_subprocess(executable.display()));
    let input_bytes = telemetry
        .is_some_and(jai_telemetry::TelemetryHandle::collects_details)
        .then(|| link_input_bytes(plan))
        .flatten();
    let result = prepared.link_with_control(control.link_control());
    if let Some(process) = process {
        process.finish(
            result.as_ref().ok().map(|_| 0),
            input_bytes,
            result
                .as_ref()
                .ok()
                .filter(|_| telemetry.is_some_and(jai_telemetry::TelemetryHandle::collects_details))
                .and_then(|_| file_size(&plan.output_path)),
        );
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn named_libraries_follow_target_not_host_conventions() {
        use jai_semantic_model::LinkerLibraryIdentity::{LogicalName, SystemFilename};
        use jai_semantic_model::ResolvedLibraryRequest::External;
        use jai_semantic_model::{FrozenTarget, Target};
        let options = NativeBuildOptions::new("image");
        for (target, request, expected) in [
            (Target::WindowsX64, LogicalName("msvcrt".into()), "msvcrt"),
            (Target::WindowsX64, LogicalName("libpng".into()), "libpng"),
            (
                Target::WindowsX64,
                SystemFilename("libPeer.LIB".into()),
                ":libPeer.LIB",
            ),
            (
                Target::MacosX64,
                LogicalName("Cocoa.framework".into()),
                "Cocoa.framework",
            ),
            (
                Target::MacosArm64,
                LogicalName("libFoo.framework".into()),
                "libFoo.framework",
            ),
            (Target::LinuxX64, LogicalName("libpng".into()), "png"),
            (Target::LinuxX64, LogicalName("libsocket".into()), "socket"),
            (
                Target::LinuxX64,
                LogicalName("org.socket".into()),
                "org.socket",
            ),
            (
                Target::MacosX64,
                LogicalName("org.socket".into()),
                "org.socket",
            ),
            (
                Target::MacosX64,
                SystemFilename("libPeer.tbd".into()),
                ":libPeer.tbd",
            ),
        ] {
            let mut plan = jai_link::LinkPlan::new(
                jai_link::OutputKind::Executable,
                "image",
                FrozenTarget::of(target),
            );
            append_resolved_library_request(
                &mut plan,
                &External(request),
                options.provider_inputs(),
            )
            .unwrap();
            assert_eq!(plan.libraries, [expected]);
        }
    }

    #[test]
    fn project_library_uses_the_targets_import_library() {
        use jai_semantic_model::{
            FrozenTarget, LinkerLibraryIdentity, ResolvedLibraryRequest, Target,
        };
        let root = jai_test_support::TestRoot::new("target-import-library");
        let options = NativeBuildOptions::new(root.join("image.exe"));
        for file in ["peer.lib", "peer.dll", "peer.so", "peer.dylib"] {
            std::fs::write(root.join(file), b"fixture").unwrap();
        }
        let request =
            ResolvedLibraryRequest::External(LinkerLibraryIdentity::Path(root.join("peer")));
        for (physical, triple) in [
            (Target::WindowsX64, "x86_64-pc-windows-msvc"),
            (Target::WindowsX64, "x86_64-custom-win32-msvc"),
            (Target::WindowsArm64, "aarch64-pc-win32-msvc"),
        ] {
            let target = FrozenTarget::resolve(
                physical,
                Some(triple),
                jai_semantic_model::TargetDelivery::Hosted,
            )
            .unwrap();
            let mut plan =
                jai_link::LinkPlan::new(jai_link::OutputKind::Executable, &options.output, target);
            append_resolved_library_request(&mut plan, &request, options.provider_inputs())
                .unwrap();
            assert_eq!(plan.archive_inputs[0].path(), root.join("peer.lib"));
        }
    }

    #[test]
    fn explicit_linker_keeps_installed_distribution_archives() {
        let root = jai_test_support::TestRoot::new("installed-explicit-linker-owner");
        let install = root.join("prefix");
        std::fs::create_dir_all(install.join("bin")).unwrap();
        std::fs::create_dir_all(install.join("modules/Preload")).unwrap();
        std::fs::write(install.join("modules/Preload/module.jai"), b"").unwrap();
        let host = jai_semantic_model::Target::HOST;
        let names = jai_module_libraries::RuntimeArchiveNames::for_target(host.default_triple());
        let installed_foreign = install.join("lib/jai").join(names.foreign_support);
        std::fs::create_dir_all(installed_foreign.parent().unwrap()).unwrap();
        std::fs::copy(
            jai_runtime::FOREIGN_SUPPORT_ARCHIVE_PATH,
            &installed_foreign,
        )
        .unwrap();
        let distribution = jai_base::CompilerDistribution::installed(&install).unwrap();
        let mut options = NativeBuildOptions::new(root.join("output"));
        let provider_inputs = jai_module_libraries::ProviderInputs::capture(
            distribution,
            jai_module_libraries::ProviderEnvironment::new(None, root.path().to_owned()),
            root.path(),
        )
        .unwrap();
        options.set_provider_inputs(provider_inputs);
        options.linker = Some(root.join("explicit-ld.lld"));

        let source = root.join("reference.c");
        let object = root.join("reference.o");
        std::fs::write(
            &source,
            "extern void __jai_write_bytes(void); void reference(void) { __jai_write_bytes(); }",
        )
        .unwrap();
        assert!(
            std::process::Command::new(jai_test_support::require_llvm_tool("clang"))
                .args(["-c", "-o"])
                .arg(&object)
                .arg(&source)
                .status()
                .unwrap()
                .success()
        );

        let linker = native_linker(&options);
        let mut plan = jai_link::LinkPlan::new(
            jai_link::OutputKind::Executable,
            root.join("program"),
            jai_semantic_model::FrozenTarget::of(host),
        );
        plan.objects.push(object);
        assert_eq!(linker.runtime_link_inputs(&plan).unwrap().archives, [
            installed_foreign.canonicalize().unwrap()
        ]);
    }
}
