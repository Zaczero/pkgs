//! The LLD/`llvm-ar` driver: the link command, the hosted C ABI it
//! adds, and the interpreter decision for executables.

use std::ffi::OsString;
use std::path::{Path, PathBuf};

use jai_semantic_model::{FrozenTarget, ObjectFormat, Target};

use crate::c_toolchain::TargetCInputs;
use crate::elf_linkage::{ElfLinkage, elf_interpreter, elf_linkage};
use crate::invocation::{
    LinkerProcessEvent, ResponseFileSyntax, invoke_linker_with_control,
    invoke_linker_with_response_syntax, invoke_output_tool,
};
use crate::runtime_archives::RuntimeArchives;
use crate::tool_resolution::ToolResolution;
use crate::{
    DevelopmentArchives, FileCustody, LinkControl, LinkError, LinkPlan, OutputKind,
    RuntimeLinkInputs, ToolSearchSource,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LinkedArtifact {
    pub path: PathBuf,
    pub output_kind: OutputKind,
    pub target: FrozenTarget,
    /// Capture notes for streams still held open by a descendant after the leader exited.
    pub custody: crate::FileCustodyReport,
}

/// An LLD executable and the command syntax it accepts.
#[derive(Clone, Debug, PartialEq, Eq)]
enum LinkDriver {
    Dedicated(ToolResolution),
    Multicall {
        tool: ToolResolution,
        flavor: LldFlavor,
    },
}

/// The ordinary link modes supported by the installed multicall executable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LldFlavor {
    Gnu,
    Coff,
    Darwin,
    Wasm,
}

impl LinkDriver {
    fn tool(&self) -> &ToolResolution {
        match self {
            Self::Dedicated(tool) | Self::Multicall { tool, .. } => tool,
        }
    }

    fn resolve(&self) -> Result<(PathBuf, Option<&'static str>), LinkError> {
        let flavor = match self {
            Self::Dedicated(_) => None,
            Self::Multicall {
                flavor: LldFlavor::Gnu,
                ..
            } => Some("gnu"),
            Self::Multicall {
                flavor: LldFlavor::Coff,
                ..
            } => Some("link"),
            Self::Multicall {
                flavor: LldFlavor::Darwin,
                ..
            } => Some("darwin"),
            Self::Multicall {
                flavor: LldFlavor::Wasm,
                ..
            } => Some("wasm"),
        };
        Ok((self.tool().resolve()?, flavor))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LldLinker {
    gnu: LinkDriver,
    coff: LinkDriver,
    darwin: LinkDriver,
    wasm: LinkDriver,
    archive: ToolResolution,
    runtime_archives: RuntimeArchives,
    jobs: jai_base::WorkerCap,
    distribution: Option<jai_base::CompilerDistribution>,
}

/// A link whose compiler-owned runtime inputs can be published before running
/// the linker. The inputs belong to this exact plan and linker configuration.
pub struct PreparedLink<'a> {
    linker: &'a LldLinker,
    plan: &'a LinkPlan,
    runtime: RuntimeLinkInputs,
}

impl<'a> PreparedLink<'a> {
    pub fn plan(&self) -> &'a LinkPlan {
        self.plan
    }

    pub fn runtime_inputs(&self) -> &RuntimeLinkInputs {
        &self.runtime
    }

    pub fn executable(&self) -> &Path {
        if self.plan.output_kind == OutputKind::StaticArchive {
            self.linker.archive_executable()
        } else {
            match self.plan.target.semantic().object_format() {
                ObjectFormat::MachO => self.linker.darwin.tool().display_path(),
                ObjectFormat::Coff => self.linker.coff.tool().display_path(),
                ObjectFormat::Wasm => self.linker.wasm.tool().display_path(),
                _ => self.linker.executable(),
            }
        }
    }

    pub fn link_with_control(self, control: LinkControl<'_>) -> Result<LinkedArtifact, LinkError> {
        self.linker
            .link_controlled(self.plan, Some(self.runtime), control)
    }
}

impl LldLinker {
    pub fn new(executable: impl Into<PathBuf>) -> Self {
        let path = std::env::var_os("PATH")
            .map(|value| std::env::split_paths(&value).collect::<Vec<_>>())
            .unwrap_or_default();
        Self::select_tools(
            None,
            Some(executable.into()),
            None,
            std::env::var_os("JAI_LLVM_AR"),
            &path,
        )
    }

    /// Choose each tool's source before probing. An explicit GNU executable
    /// takes precedence over its environment override. Neither changes PE, Mach-O or wasm
    /// selection. Only installations explicitly using external LLVM search for
    /// host tools. Invalid overrides never fall back.
    pub fn select_tools(
        distribution: Option<&jai_base::CompilerDistribution>,
        gnu_executable: Option<PathBuf>,
        lld_override: Option<OsString>,
        archive_override: Option<OsString>,
        path: &[PathBuf],
    ) -> Self {
        let mut discover = crate::tool_resolution::llvm_discovery(path);
        let installed_bin = distribution.and_then(jai_base::CompilerDistribution::bin_directory);
        let installed_tool = |bin: &Path, name: &str, external: &str| {
            if cfg!(any(windows, target_os = "macos")) {
                ToolResolution::installed(bin, name, external, path)
            } else {
                ToolResolution::fixed(name, bin.join(name), ToolSearchSource::Distribution)
            }
        };
        let installed_lld = installed_bin.as_ref().map(|bin| {
            let external = if cfg!(windows) {
                "lld-link"
            } else {
                "ld64.lld"
            };
            installed_tool(bin, jai_base::CompilerDistribution::LLD_FILENAME, external)
        });
        // A discovered ld.lld is a multicall tool, unlike an explicit GNU
        // wrapper. Probe ld64.lld only on a real miss, not an I/O error or
        // a broken installation. JAI_LLD only changes GNU links.
        let default_lld = installed_lld
            .clone()
            .unwrap_or_else(|| discover("ld.lld", "JAI_LLD", None));
        let darwin =
            if installed_lld.is_none() && matches!(default_lld, ToolResolution::Missing { .. }) {
                LinkDriver::Dedicated(discover("ld64.lld", "PATH", None))
            } else {
                LinkDriver::Multicall {
                    tool: default_lld.clone(),
                    flavor: LldFlavor::Darwin,
                }
            };
        let gnu = match (gnu_executable, lld_override) {
            (Some(executable), _) => LinkDriver::Dedicated(ToolResolution::Explicit(executable)),
            (None, Some(name)) => LinkDriver::Dedicated(discover("ld.lld", "JAI_LLD", Some(name))),
            (None, None) if installed_lld.is_some() => LinkDriver::Multicall {
                tool: default_lld,
                flavor: LldFlavor::Gnu,
            },
            (None, None) => LinkDriver::Dedicated(default_lld),
        };
        let coff = match (std::env::var_os("JAI_LLD_LINK"), &installed_lld) {
            (None, Some(tool)) => LinkDriver::Multicall {
                tool: tool.clone(),
                flavor: LldFlavor::Coff,
            },
            (override_name, _) => {
                #[cfg(windows)]
                let from_path = override_name.is_none();
                let tool = discover("lld-link", "JAI_LLD_LINK", override_name);
                #[cfg(windows)]
                let tool = if from_path {
                    crate::coff::installed_llvm_fallback(tool)
                } else {
                    tool
                };
                LinkDriver::Dedicated(tool)
            },
        };
        let wasm = match installed_lld {
            Some(tool) => LinkDriver::Multicall {
                tool,
                flavor: LldFlavor::Wasm,
            },
            None => LinkDriver::Dedicated(discover("wasm-ld", "PATH", None)),
        };
        let archive = match (archive_override, installed_bin) {
            (None, Some(bin)) => installed_tool(
                &bin,
                jai_base::CompilerDistribution::LLVM_AR_FILENAME,
                "llvm-ar",
            ),
            (override_name, _) => discover("llvm-ar", "JAI_LLVM_AR", override_name),
        };
        Self {
            gnu,
            coff,
            darwin,
            wasm,
            archive,
            runtime_archives: RuntimeArchives::default(),
            jobs: jai_base::WorkerCap::HostDefault,
            distribution: None,
        }
    }

    pub fn executable(&self) -> &Path {
        self.gnu.tool().display_path()
    }

    pub fn archive_executable(&self) -> &Path {
        self.archive.display_path()
    }

    /// Limit independent input queries and the invoked LLD thread pool.
    pub fn with_jobs(mut self, jobs: jai_base::WorkerCap) -> Self {
        self.jobs = jobs;
        self
    }

    pub fn with_archive_executable(mut self, archive: impl Into<PathBuf>) -> Self {
        self.archive = ToolResolution::Explicit(archive.into());
        self
    }

    /// Link the exact archives of a Cargo-built compiler. They take precedence
    /// over an installed distribution's archives, and a missing one is an
    /// error rather than a reason to search elsewhere.
    pub fn with_development_archives(mut self, archives: DevelopmentArchives) -> Self {
        self.runtime_archives.set_development(archives);
        self
    }

    /// Select archive ownership from the validated compiler distribution,
    /// independently of which linker executable this instance uses.
    pub fn with_distribution_archives(
        mut self,
        distribution: &jai_base::CompilerDistribution,
        development: DevelopmentArchives,
    ) -> Self {
        self.distribution = Some(distribution.clone());
        self.runtime_archives = match distribution.layout() {
            jai_base::DistributionLayout::Development => {
                let mut archives = RuntimeArchives::default();
                archives.set_development(development);
                archives
            },
            jai_base::DistributionLayout::Installed => RuntimeArchives::installed(
                distribution
                    .archive_directory()
                    .expect("installed distributions have an archive directory"),
                development.runtime_identity.source,
            ),
        };
        self
    }

    pub fn link(&self, plan: &LinkPlan) -> Result<LinkedArtifact, LinkError> {
        self.link_with_control(plan, LinkControl::default())
    }

    /// Link `plan`, reporting each spawned process and its elapsed time.
    pub fn link_with_process_observer(
        &self,
        plan: &LinkPlan,
        observer: &mut dyn FnMut(LinkerProcessEvent) -> Result<(), String>,
        files: FileCustody,
    ) -> Result<LinkedArtifact, LinkError> {
        self.link_with_control(plan, LinkControl {
            observer: Some(observer),
            files,
            cancellation: None,
        })
    }

    pub fn link_with_control(
        &self,
        plan: &LinkPlan,
        control: LinkControl<'_>,
    ) -> Result<LinkedArtifact, LinkError> {
        self.link_controlled(plan, None, control)
    }

    fn link_controlled(
        &self,
        plan: &LinkPlan,
        runtime: Option<RuntimeLinkInputs>,
        mut control: LinkControl<'_>,
    ) -> Result<LinkedArtifact, LinkError> {
        let result = self.link_impl(plan, runtime, &mut control);
        if control.files.is_unknown() {
            plan.preserve_provider_inputs();
        }
        match result {
            Ok(mut artifact) => {
                control
                    .check_admission()
                    .map_err(|error| error.with_cleanup(control.files.snapshot()))?;
                let report = control.files.snapshot();
                if report.unknown.is_some() {
                    return Err(LinkError::Driver {
                        operation: "settle linked artifact custody",
                        message: "linked artifact has unknown producer custody".into(),
                    }
                    .with_cleanup(report));
                }
                artifact.custody = report;
                Ok(artifact)
            },
            Err(error) => Err(error.with_cleanup(control.files.snapshot())),
        }
    }

    fn link_impl(
        &self,
        plan: &LinkPlan,
        runtime: Option<RuntimeLinkInputs>,
        control: &mut LinkControl<'_>,
    ) -> Result<LinkedArtifact, LinkError> {
        control.check_admission()?;
        plan.validate()?;
        if plan.output_kind == OutputKind::StaticArchive {
            let archive = self.archive.resolve()?;
            let mut arguments = vec![
                OsString::from("rcsD"),
                plan.output_path.clone().into_os_string(),
            ];
            arguments.extend(plan.objects.iter().cloned().map(PathBuf::into_os_string));
            invoke_output_tool(&archive, &plan.output_path, &arguments, control.reborrow())?;
            self.validate_publication(plan)?;
            return Ok(LinkedArtifact {
                path: plan.output_path.clone(),
                output_kind: plan.output_kind,
                target: plan.target.clone(),
                custody: crate::FileCustodyReport::default(),
            });
        }
        let format = plan.target.semantic().object_format();
        let (executable, flavor) = match format {
            ObjectFormat::Elf => self.gnu.resolve()?,
            ObjectFormat::MachO => self.darwin.resolve()?,
            ObjectFormat::Wasm => self.wasm.resolve()?,
            ObjectFormat::Coff => {
                crate::coff::validate(plan)?;
                self.coff.resolve()?
            },
        };
        let mut runtime = match runtime {
            Some(runtime) => runtime,
            None => self.runtime_link_inputs(plan)?,
        };
        let _debug_runtime = if format == ObjectFormat::Elf && plan.keep_debug_info {
            runtime.prepare_debug_runtime(&plan.output_path, control.files.clone())?
        } else {
            None
        };
        let (mut arguments, links_shared_libc) = self.linker_arguments(plan, runtime, control)?;
        let _section_script = if format == ObjectFormat::Elf
            && plan.output_kind != OutputKind::Relocatable
            && let Some(contents) = plan.compiler_sections.default_script()?
        {
            let script = crate::invocation::write_generated_input(
                &plan.output_path,
                "sections.ld",
                contents.as_bytes(),
                control.files.clone(),
            )?;
            // A caller's explicit -T/--script (and later --default-script) owns placement instead.
            let mut arg = OsString::from("--default-script=");
            arg.push(script.path());
            arguments.insert(0, arg);
            Some(script)
        } else {
            None
        };
        let artifact = LinkedArtifact {
            path: plan.output_path.clone(),
            output_kind: plan.output_kind,
            target: plan.target.clone(),
            custody: crate::FileCustodyReport::default(),
        };
        if format != ObjectFormat::Elf
            || !matches!(
                plan.output_kind,
                OutputKind::Executable | OutputKind::PositionIndependentExecutable
            )
        {
            let _natvis = if format == ObjectFormat::Coff && plan.debug_database.is_some() {
                let file = crate::invocation::write_generated_input(
                    &plan.output_path,
                    "jai.natvis",
                    include_bytes!("coff/jai.natvis"),
                    control.files.clone(),
                )?;
                let mut arg = OsString::from("/natvis:");
                arg.push(file.path());
                arguments.push(arg);
                Some(file)
            } else {
                None
            };
            let syntax = match format {
                ObjectFormat::Coff => ResponseFileSyntax::Coff,
                ObjectFormat::MachO => ResponseFileSyntax::Gnu,
                ObjectFormat::Elf | ObjectFormat::Wasm => ResponseFileSyntax::HostDefault,
            };
            invoke_linker_with_response_syntax(
                &executable,
                &plan.output_path,
                flavor,
                syntax,
                &arguments,
                control.reborrow(),
            )?;
            if format == ObjectFormat::Coff {
                crate::coff::check_outputs(plan)?;
            }
            self.validate_publication(plan)?;
            return Ok(artifact);
        }
        // An executable names an interpreter exactly when its image is
        // dynamic. The hosted runtime links the shared C library, so that
        // image is dynamic without asking. Otherwise lld alone resolves
        // logical names, linker scripts, state-stack options, and as-needed
        // state, so link without an interpreter first and let the image's
        // PT_DYNAMIC decide whether the final link needs one.
        let probed = !links_shared_libc;
        if probed {
            let decision = arguments.len();
            append_dynamic_linker_argument(&mut arguments, None);
            invoke_linker_with_control(
                &executable,
                &plan.output_path,
                flavor,
                &arguments,
                control.reborrow(),
            )?;
            if elf_linkage(&plan.output_path)? != Some(ElfLinkage::Dynamic) {
                self.validate_publication(plan)?;
                return Ok(artifact);
            }
            arguments.truncate(decision);
        }
        let interpreter = match plan
            .startup
            .as_ref()
            .and_then(|startup| startup.dynamic_linker.clone())
        {
            Some(interpreter) => interpreter,
            None => PathBuf::from(elf_interpreter(&plan.target)?),
        };
        append_dynamic_linker_argument(&mut arguments, Some(&interpreter));
        invoke_linker_with_control(
            &executable,
            &plan.output_path,
            flavor,
            &arguments,
            control.reborrow(),
        )?;
        if probed && elf_linkage(&plan.output_path)? != Some(ElfLinkage::Dynamic) {
            return Err(LinkError::Driver {
                operation: "inspect linked ELF",
                message: "dynamic link probe and final link disagree".into(),
            });
        }
        self.validate_publication(plan)?;
        Ok(artifact)
    }

    fn validate_publication(&self, plan: &LinkPlan) -> Result<(), LinkError> {
        let target = plan.target.semantic();
        if plan.snapshot_target.is_none() && plan.compiler_sections.is_empty() {
            return Ok(());
        }
        let bytes = std::fs::read(&plan.output_path).map_err(|error| LinkError::Driver {
            operation: "read linked snapshot artifact",
            message: format!("{}: {error}", plan.output_path.display()),
        })?;
        plan.compiler_sections
            .validate(&bytes, plan.output_kind, target)?;
        let Some(target) = plan.snapshot_target.as_ref() else {
            return Ok(());
        };
        crate::snapshot::validate_snapshot_artifact(
            &bytes,
            plan.output_kind,
            target,
            &plan.snapshot_requirements,
        )
        .map_err(LinkError::Snapshot)
    }

    /// Compiler-owned archives and system libraries a link of `plan` adds.
    pub fn runtime_link_inputs(&self, plan: &LinkPlan) -> Result<RuntimeLinkInputs, LinkError> {
        self.runtime_archives
            .prepare(plan, self.distribution.as_ref())
    }

    /// Validate the link plan and select its compiler-owned archives once.
    /// A custom linker may consume these inputs without using the built-in linker.
    pub fn prepare<'a>(&'a self, plan: &'a LinkPlan) -> Result<PreparedLink<'a>, LinkError> {
        plan.validate()?;
        Ok(PreparedLink {
            linker: self,
            plan,
            runtime: self.runtime_link_inputs(plan)?,
        })
    }

    /// The link command's arguments, and whether they link the shared C
    /// library (which makes an executable dynamic).
    fn linker_arguments(
        &self,
        plan: &LinkPlan,
        mut runtime: RuntimeLinkInputs,
        control: &mut LinkControl<'_>,
    ) -> Result<(Vec<OsString>, bool), LinkError> {
        let format = plan.target.semantic().object_format();
        if format == ObjectFormat::Coff {
            let mut arguments = plan.arguments(&runtime.archives)?;
            crate::coff::add_libraries(&mut arguments, &runtime.libraries)?;
            if let jai_base::WorkerCap::Limited(jobs) = self.jobs {
                arguments.push(format!("/threads:{jobs}").into());
            }
            return Ok((arguments, false));
        }
        let c_runtime = format == ObjectFormat::Elf
            && plan
                .startup
                .as_ref()
                .is_some_and(|startup| startup.entry_symbol.is_none());
        // A relocatable object remains an input to a downstream
        // link; it keeps its C-library references instead of linking libc now.
        let links_shared_libc = plan.output_kind != OutputKind::Relocatable
            && (runtime.links_shared_libc() || c_runtime);
        let needs_target_c =
            format == ObjectFormat::Elf && (links_shared_libc || !plan.libraries.is_empty());
        if needs_target_c
            && runtime.aarch64_environment.is_none()
            && plan.target.physical() == Target::LinuxArm64
            && plan.target.physical() != Target::HOST
        {
            let distribution = self.distribution.as_ref().ok_or_else(|| {
                LinkError::TargetRuntimeEnvironment(crate::RuntimeEnvironmentError::Missing {
                    directory: PathBuf::from(format!(
                        "target/aarch64-environment/{}/",
                        crate::AARCH64_LINUX_TRIPLE
                    )),
                    distribution_root: PathBuf::from("."),
                    layout: jai_base::DistributionLayout::Development,
                    message: "compiler distribution is unavailable".into(),
                })
            })?;
            runtime.aarch64_environment = Some(
                crate::Aarch64Environment::resolve(distribution)
                    .map_err(LinkError::TargetRuntimeEnvironment)?,
            );
        }
        let c_inputs = if needs_target_c {
            Some(TargetCInputs::for_target(
                &plan.target,
                runtime.aarch64_environment.as_ref(),
                control,
            )?)
        } else {
            None
        };
        let mut arguments = if format == ObjectFormat::MachO {
            crate::macho::arguments(plan, &runtime, control.reborrow_without_observer())?
        } else {
            plan.arguments(&runtime.archives)?
        };
        // Supply defaults before raw arguments: a workspace can override them.
        if format == ObjectFormat::Elf
            && links_shared_libc
            && matches!(
                plan.output_kind,
                OutputKind::Executable | OutputKind::PositionIndependentExecutable
            )
        {
            arguments.splice(0..0, ["-z", "relro", "-z", "now"].map(OsString::from));
        }
        if let jai_base::WorkerCap::Limited(jobs) = self.jobs {
            arguments.insert(0, format!("--threads={jobs}").into());
        }
        if let Some(sysroot) = c_inputs.as_ref().and_then(TargetCInputs::target_sysroot) {
            let mut argument = OsString::from("--sysroot=");
            argument.push(sysroot);
            arguments.insert(0, argument);
        }
        if let Some(inputs) = c_inputs.as_ref() {
            // LLD searches all -L directories in command-line order, including
            // for earlier -l operands. A raw `-l foo` must not move the SDK
            // ahead of workspace paths (or behave differently from `-lfoo`).
            if links_shared_libc {
                let directories =
                    inputs.runtime_directories(!plan.libraries.is_empty(), self.jobs, control)?;
                link_hosted_c_abi(
                    &mut arguments,
                    &plan.libraries,
                    &runtime.libraries,
                    directories,
                );
            } else {
                let directory =
                    inputs.system_library_directory(control.reborrow_without_observer())?;
                arguments.extend([OsString::from("-L"), directory.into_os_string()]);
            }
        }
        if c_runtime {
            let c_inputs = c_inputs.as_ref().expect("C startup has admitted C inputs");
            let first_input = plan
                .startup
                .iter()
                .flat_map(|startup| startup.objects.iter())
                .chain(plan.objects.iter())
                .next()
                .and_then(|first| {
                    arguments
                        .iter()
                        .position(|argument| argument == first.as_os_str())
                })
                .unwrap_or(arguments.len());
            let start = if plan.output_kind == OutputKind::PositionIndependentExecutable {
                "Scrt1.o"
            } else {
                "crt1.o"
            };
            arguments.splice(
                first_input..first_input,
                [
                    c_inputs.file(start, control.reborrow_without_observer())?,
                    c_inputs.file("crti.o", control.reborrow_without_observer())?,
                ]
                .map(PathBuf::into_os_string),
            );
            arguments.push(
                c_inputs
                    .file("crtn.o", control.reborrow_without_observer())?
                    .into_os_string(),
            );
        }
        Ok((arguments, links_shared_libc))
    }
}

/// Add the hosted C ABI: the shared C library, the `system_libraries` the
/// compiler's hosted archives need besides it, and the C compiler's runtime.
///
/// Optional system libraries are recorded by the code that emits their
/// references; each hosted archive's fixed closure comes with its inputs.
fn link_hosted_c_abi(
    arguments: &mut Vec<OsString>,
    plan_libraries: &[String],
    system_libraries: &[String],
    runtime_paths: Vec<PathBuf>,
) {
    for library in std::iter::once("c").chain(system_libraries.iter().map(String::as_str)) {
        // Only typed libraries follow the runtime archives in this linker
        // state. An earlier raw `-l c` may be scoped to -Bstatic, for example.
        if plan_libraries.iter().any(|name| name == library) {
            continue;
        }
        // Scope this to compiler-supplied optional libraries. Explicit -l
        // inputs (including ones with constructor effects) keep caller policy.
        let optional = matches!(library, "m" | "dl" | "pthread");
        if optional {
            arguments.extend([
                OsString::from("--push-state"),
                OsString::from("--as-needed"),
            ]);
        }
        arguments.push(OsString::from("-l"));
        arguments.push(OsString::from(library));
        if optional {
            arguments.push("--pop-state".into());
        }
    }
    for parent in runtime_paths {
        if !arguments
            .array_windows()
            .any(|[flag, path]| flag == "-L" && path == parent.as_os_str())
        {
            arguments.extend([OsString::from("-L"), parent.into_os_string()]);
        }
    }
    arguments.extend([
        OsString::from("-l:libgcc.a"),
        OsString::from("-l:libgcc_eh.a"),
    ]);
}

fn append_dynamic_linker_argument(arguments: &mut Vec<OsString>, dynamic_linker: Option<&Path>) {
    match dynamic_linker {
        Some(path) => arguments.extend([
            OsString::from("--dynamic-linker"),
            path.to_owned().into_os_string(),
        ]),
        None => arguments.push(OsString::from("--no-dynamic-linker")),
    }
}
