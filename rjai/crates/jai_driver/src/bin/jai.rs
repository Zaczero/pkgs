//! Parse the command line, run the compiler and report diagnostics.

#![forbid(unsafe_code)]
#![deny(clippy::disallowed_types)]

#[path = "jai/cpu.rs"]
mod cpu;
#[path = "jai/options.rs"]
mod options;
#[path = "jai/reports.rs"]
mod reports;
#[path = "jai/setup.rs"]
mod setup;
use std::fs;
use std::io::{self, IsTerminal, Write};
#[cfg(target_os = "linux")]
use std::os::unix::fs::MetadataExt;
#[cfg(unix)]
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::{Arc, Mutex};

use jai_base::CompilerDistribution;
use jai_driver::native::{
    DriverNativeStartupPlan, NativeBuildOptions, NativeBuildResult, NativeEmissionContext,
    PreparedNativeOutput, StagedNative, stage_certified_native,
};
use jai_driver::{DriverError, ProviderInputs, write_developer_ice_report};
use jai_link::OutputKind;
use jai_module_libraries::ProviderEnvironment;
use jai_session::{
    CheckResult, NativeBuildOutcome, NativeBuildPlanOutput, OutputType, OutputWorkspace,
    SessionError, StartupPlan, Target, WorkspaceId, check_entry_with_reports,
    plan_native_invocation_with_publisher, run_metaprogram,
};
use options::{Args, Invocation, Mode, parse};
use reports::Reports;

type Error = Box<dyn std::error::Error>;

#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn usage_error(error: &options::UsageError) -> ExitCode {
    let mut out = io::stderr().lock();
    let report = jai_driver::DriverDiagnostic::source_free(jai_base::UnitId(0), &error.message, 0);
    let _printed =
        report
            .report
            .write_annotated(&mut out, !error.msvc && use_color_mode(error.color), &[]);
    let synopsis = match error.command {
        None => "jai main.jai [options] | jai run main.jai [-- ARG ...] | jai help",
        Some(Mode::Inspect(())) => "jai inspect layout|expand|asm|ir FILE.jai [NAME] [options]",
        Some(Mode::Eval(())) => "jai eval CODE [options] [-- ARG ...]",
        Some(Mode::Check) => "jai check main.jai [options] [-- ARG ...]",
        Some(Mode::Run) => "jai run main.jai [options] [-- ARG ...]",
        Some(Mode::Build) => "jai build main.jai [options] [-- ARG ...]",
        Some(Mode::Meta) => "jai meta build.jai [options] [-- ARG ...]",
        Some(Mode::Doc(())) => options::DOC_SYNOPSIS,
    };
    let _printed = writeln!(out, "Usage: {synopsis}");
    ExitCode::from(2)
}

/// Executable entry point for `jai`.
fn main() -> ExitCode {
    let result = match parse(std::env::args_os().collect()) {
        Ok(Invocation::Compile(args)) => run(*args),
        Ok(Invocation::Doc {
            query,
            roots,
            color,
        }) => match documentation(query, roots) {
            Ok(text) => stdout_text(&text),
            Err(error) => {
                let failure = jai_driver::DriverDiagnostic::source_free(
                    jai_base::UnitId(0),
                    error.to_string(),
                    0,
                );
                let _printed = failure.report.write_annotated(
                    &mut io::stderr().lock(),
                    use_color_mode(color),
                    &[],
                );
                Ok(ExitCode::FAILURE)
            },
        },
        Ok(Invocation::Help(topic)) => stdout_text(&options::help(topic)),
        Ok(Invocation::Version) => {
            stdout_text(&format!("{}\n", jai_base::compiler_version_label()))
        },
        Err(error) => return usage_error(&error),
    };
    match result {
        Ok(code) => code,
        Err(error) => {
            let message = jai_base::escape_terminal_controls(&error.to_string());
            let _printed = writeln!(io::stderr().lock(), "jai: {message}");
            ExitCode::FAILURE
        },
    }
}

fn installed_modules(distribution: &CompilerDistribution) -> (PathBuf, Option<&'static str>) {
    const VARIABLE: &str = "JAI_MODULES_DIR";
    match std::env::var_os(VARIABLE) {
        Some(path) => (path.into(), Some(VARIABLE)),
        None => (distribution.module_root(), None),
    }
}

fn documentation(query: jai_session::doc::Query, mut roots: Vec<PathBuf>) -> Result<String, Error> {
    let distribution = CompilerDistribution::current()?;
    roots.push(PathBuf::from("modules"));
    roots.push(installed_modules(&distribution).0);
    Ok(jai_session::doc::browse(&roots, query)?)
}

fn stdout_text(text: &str) -> Result<ExitCode, Error> {
    let mut stdout = io::stdout().lock();
    match stdout
        .write_all(text.as_bytes())
        .and_then(|()| stdout.flush())
    {
        Ok(()) => Ok(ExitCode::SUCCESS),
        Err(error) if error.kind() == io::ErrorKind::BrokenPipe => Ok(ExitCode::SUCCESS),
        Err(error) => Err(error.into()),
    }
}

enum CompileOutcome {
    Exit(ExitCode),
    Launch {
        artifact: PublishedArtifact,
        distribution: CompilerDistribution,
    },
}

fn run(mut args: Args) -> Result<ExitCode, Error> {
    let mut reports = Reports::new(&args)?;
    if cfg!(feature = "static-llvm") && std::env::var_os("JAI_LIBLLVM").is_some() {
        let warning = jai_driver::DriverDiagnostic::source_free_with_severity(
            jai_base::UnitId(0),
            jai_base::Severity::Warning,
            "JAI_LIBLLVM is ignored: this compiler links LLVM statically",
            0,
        );
        reports.diagnostics(&args, *warning.report, &warning.workspace_by_group)?;
    }
    let result = compile(&mut args, &mut reports).or_else(|error| {
        let Some(SessionError::Terminated(stop)) = error.downcast_ref::<SessionError>() else {
            return Err(error);
        };
        for failure in stop.reports() {
            match failure {
                SessionError::Check(report) => outputs(&args, &mut reports, report)?,
                _ => report_error(&args, &mut reports, failure, None)?,
            }
        }
        let Some(code) = stop.effective_exit() else {
            return Ok(CompileOutcome::Exit(ExitCode::FAILURE));
        };
        // A successful file listing must end in exactly one assembly record.
        // A guest-requested exit (even zero) stopped before we could emit it.
        if args.file_assembly() {
            return Err(format!(
                "compile-time code exited with status {code} before assembly was emitted"
            )
            .into());
        }
        if !(0..=127).contains(&code) {
            return Err(format!(
                "compile-time code exited with status {code}, outside the supported range 0–127"
            )
            .into());
        }
        Ok(CompileOutcome::Exit(ExitCode::from(code as u8)))
    });
    let result = result.or_else(|error| {
        match error.downcast::<DriverError>() {
            Ok(error) => {
                let failure = error.into_diagnostic_report();
                developer_report(&failure);
                reports.diagnostics(&args, *failure.report, &failure.workspace_by_group)?;
            },
            Err(error) => report_error(&args, &mut reports, error.as_ref(), None)?,
        }
        Ok::<_, Error>(CompileOutcome::Exit(ExitCode::FAILURE))
    });
    // The compiler owns this file, not the child. Close it before launching,
    // and do not let an error closing it hide a primary compilation error.
    let finished = reports.finish(&args);
    let outcome = result?;
    finished?;
    match outcome {
        CompileOutcome::Exit(code) => Ok(code),
        CompileOutcome::Launch {
            artifact,
            distribution,
        } => launch(&artifact, &args, &distribution),
    }
}

fn report_error(
    args: &Args,
    reports: &mut Reports,
    error: &(dyn std::error::Error + 'static),
    workspace: Option<&jai_base::DiagnosticWorkspace>,
) -> io::Result<()> {
    if matches!(
        error.downcast_ref::<SessionError>(),
        Some(SessionError::Reported)
    ) {
        return Ok(());
    }
    if let Some((report, workspaces)) = error
        .downcast_ref::<SessionError>()
        .and_then(SessionError::callback_report)
    {
        return reports.diagnostics(args, report, &workspaces);
    }
    if let Some(report) = error
        .downcast_ref::<SessionError>()
        .and_then(SessionError::lowering_report)
    {
        let report = jai_driver::DriverDiagnostic {
            workspace_by_group: vec![workspace.cloned(); report.groups().len()],
            report: Box::new(report),
        };
        developer_report(&report);
        reports.diagnostics(args, *report.report, &report.workspace_by_group)
    } else {
        // A path in an unstructured I/O error can itself contain newlines.
        let mut message = error.to_string();
        if !args.jsonl && !args.msvc_format {
            message = message.replace('\n', "\\n");
        }
        let failure = jai_driver::DriverDiagnostic::source_free(jai_base::UnitId(0), message, 0);
        reports.diagnostics(args, *failure.report, &[workspace.cloned()])
    }
}

fn inspect(
    args: &Args,
    reports: &mut Reports,
    query: &options::Inspection,
) -> Result<CompileOutcome, Error> {
    let query =
        match query {
            options::Inspection::Layout(name) => jai_session::Inspection::Layout(name.as_deref()),
            options::Inspection::Expand => jai_session::Inspection::Expand,
            options::Inspection::Code(format, selector) => {
                let result =
                    jai_session::inspect_code(&args.entry(), &args.config, selector.as_ref());
                if let Err(SessionError::Entry(message)) = result {
                    return Err(DriverError::Diagnostic(
                        jai_driver::DriverDiagnostic::source_free(jai_base::UnitId(0), message, 0),
                    )
                    .into());
                }
                let Some((plan, target, selection)) = checked(args, reports, result)? else {
                    return Ok(CompileOutcome::Exit(ExitCode::FAILURE));
                };
                let temp = tempfile::tempdir()?;
                let mut options = delivery_options(args, temp.path().join("inspect"), &target);
                let handle = reports.telemetry.as_ref().and_then(|t| t.handle());
                let (checked, prepared, context) =
                    prepare_emission(args, reports, plan, &mut options, handle.as_ref())?;
                let text = jai_driver::native::inspect_native(
                    prepared,
                    &options,
                    context,
                    selection,
                    *format,
                    jai_codegen_llvm::CodegenMode::SourceAssembly,
                )
                .map_err(|e| native_error(e, &checked))?;
                reports.write_stdout(text.as_bytes())?;
                return Ok(CompileOutcome::Exit(ExitCode::SUCCESS));
            },
        };
    let (out, checked) = jai_session::inspect(&args.entry(), &args.config, query)?;
    reports.write_stdout(&out)?;
    outputs(args, reports, &checked)?;
    Ok(CompileOutcome::Exit(if checked.is_ok() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }))
}

fn enter_project(args: &mut Args, cwd: &Path) -> Result<(), Error> {
    // Resolve invocation paths before entering the project. Compile-time code
    // and the launched program inherit the project directory, not the driver’s
    // interpretation of command-line operands.
    if !args.no_cwd
        && let Some(parent) = args.entry().parent().filter(|p| !p.as_os_str().is_empty())
    {
        let directory = cwd.join(parent);
        args.anchor_sources(cwd);
        for path in &mut args.config.module_dirs {
            *path = cwd.join(&*path);
        }
        std::env::set_current_dir(&directory)
            .map_err(|e| format!("{}: {e}", directory.display()))?;
    }
    Ok(())
}

fn compile(args: &mut Args, reports: &mut Reports) -> Result<CompileOutcome, Error> {
    let distribution = CompilerDistribution::current()?;
    for dir in &args.missing_dirs {
        let warning = jai_driver::DriverDiagnostic::source_free_with_severity(
            jai_base::UnitId(0),
            jai_base::Severity::Warning,
            format!("module search directory `{}` does not exist", dir.display()),
            0,
        );
        reports.diagnostics(args, *warning.report, &warning.workspace_by_group)?;
    }
    let cwd = reports.cwd.as_path();
    // Anchor before any project or guest chdir. Still use create_new at
    // write time; preflight must not leave an empty file on build failure.
    if let Some(trace) = &mut args.trace {
        let path = trace.display();
        match fs::symlink_metadata(&*trace) {
            Ok(_) => return Err(format!(
                "cannot create trace `{path}`: file already exists; choose a new path for `--trace`"
            )
            .into()),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {},
            Err(e) => return Err(format!("cannot inspect trace `{path}`: {e}").into()),
        }
        *trace = cwd.join(&*trace);
    }
    let implicit_dirs = args.config.module_dirs.len();
    if matches!(args.mode, Mode::Eval(_)) {
        args.config.module_dirs.push(cwd.join("modules"));
    } else if let Some(modules) = args.entry().parent().map(|dir| dir.join("modules")) {
        args.config.module_dirs.push(modules);
    }
    let (modules, variable) = installed_modules(&distribution);
    args.config.module_root_variable = variable;
    args.config.module_dirs.push(modules);
    args.config.provider_inputs = ProviderInputs::capture(
        distribution.clone(),
        ProviderEnvironment::capture(distribution.layout()),
        cwd,
    )?;
    let assembly = args.file_assembly();
    args.config.check_unused = (assembly
        || matches!(args.mode, Mode::Check | Mode::Build | Mode::Run))
        && args.default_build()
        && args.setup_sources.is_empty()
        && args.plugins().is_empty()
        && std::env::var_os("JAI_CHECK_UNUSED").is_some_and(|value| value == "1");
    if matches!(args.mode, Mode::Check | Mode::Inspect(_)) {
        enter_project(args, cwd)?;
    }
    if assembly || args.mode == Mode::Check {
        args.config.automatic_check = setup::automatic_check(args);
    }
    let analysis = match &args.mode {
        Mode::Inspect(query) => return inspect(args, reports, query),
        Mode::Check => {
            let targets = Targets::new(args, reports, None);
            let mut publisher = &targets;
            let result =
                check_entry_with_reports(&args.entry(), &args.config, Some(&mut publisher));
            let reports = targets.state.into_inner().unwrap();
            let Some(report) = checked(args, reports, result)? else {
                return Ok(CompileOutcome::Exit(ExitCode::FAILURE));
            };
            Some(report)
        },
        Mode::Eval(code) => Some(jai_session::eval(&code.text, &code.inputs, &args.config)?),
        _ => None,
    };
    if let Some(result) = analysis {
        outputs(args, reports, &result)?;
        return Ok(CompileOutcome::Exit(if result.is_ok() {
            ExitCode::SUCCESS
        } else {
            ExitCode::FAILURE
        }));
    }
    if let Some(name) = &args.meta_file {
        let dirs = &args.config.module_dirs;
        let roots = args
            .meta_dirs
            .iter()
            .copied()
            .chain(implicit_dirs..dirs.len())
            .map(|i| dirs[i].as_path());
        let selected = setup::resolve_meta(name, roots)?;
        let template = dirs
            .last()
            .expect("stock modules")
            .join(setup::DEFAULT_METAPROGRAM);
        args.meta_file = if setup::same_file(&selected, &template)? {
            if args.sources().len() == 0 {
                return Err("`Default_Metaprogram` needs a source file".into());
            }
            None
        } else {
            Some(selected)
        };
    }
    let cwd = reports.cwd.as_path();
    args.config.protected_sources = Some(jai_session::InvocationSources::new(
        args.sources().map(|path| cwd.join(path)),
    ));
    let default_build = args.default_build();
    if !default_build {
        Arc::make_mut(&mut args.config.arguments).use_custom_metaprogram();
    }
    if default_build && args.mode == Mode::Run && setup::stock_autorun(args)? {
        let failure = jai_driver::DriverDiagnostic::source_free(
            jai_base::UnitId(0),
            "`run` and `+Autorun` would both launch the program; use only one",
            0,
        );
        reports.diagnostics(args, *failure.report, &failure.workspace_by_group)?;
        return Ok(CompileOutcome::Exit(ExitCode::from(2)));
    }
    if default_build {
        enter_project(args, cwd)?;
    }
    if default_build && args.trace.is_some() {
        ensure_distinct_trace_path(args, &cwd.join(args.entry_output()))?;
    }
    let checker = setup::automatic_check(args);
    args.setup_source =
        if default_build && (!args.setup_sources.is_empty() || !args.plugins().is_empty()) {
            Some(setup::default_metaprogram(args, cwd, checker)?)
        } else {
            None
        };
    if args.setup_source.is_none() || checker == Some(jai_session::checks::AutomaticCheck::Stock) {
        args.config.automatic_check = checker;
    }
    args.config.retain_run_root = args.mode == Mode::Run;
    let run_artifacts = (args.mode == Mode::Run).then(RunArtifacts::default);
    let targets = Targets::new(args, reports, run_artifacts.as_ref());
    let mut publisher = &targets;
    let result = if let Some(setup) = &args.setup_source {
        jai_session::run_default_metaprogram(Arc::clone(setup), &args.config, &mut publisher)
            .map(NativeBuildOutcome::NoOutput)
    } else if args.mode == Mode::Meta || args.meta_file.is_some() {
        let entry = args.entry();
        let build_file = args.meta_file.as_deref().unwrap_or(&entry);
        run_metaprogram(build_file, &args.config, &mut publisher).map(NativeBuildOutcome::NoOutput)
    } else {
        plan_native_invocation_with_publisher(&args.config, &mut publisher)
    };
    let reports = targets.state.into_inner().unwrap();
    let Some(plan) = checked(args, reports, result)? else {
        return Ok(CompileOutcome::Exit(ExitCode::FAILURE));
    };
    match plan {
        NativeBuildOutcome::Native {
            mut plan,
            options: target_options,
        } => {
            if !reports.claims.is_empty() && args.output.is_some() {
                return Err("-o cannot be used with multiple output workspaces".into());
            }
            let target = plan.frozen_target.physical();
            let output = args
                .workspace_output(
                    &reports.cwd,
                    WorkspaceId::BUILD,
                    &target_options,
                    plan.frozen_target.language_os(),
                )?
                .expect("build workspace has a default name");
            let workspace = OutputWorkspace {
                id: WorkspaceId::BUILD,
                name: String::new(),
                invocation_root: true,
            };
            check_destination(&reports.claims, &workspace, &output)?;
            let options = delivery_options(args, output, &target_options);
            ensure_distinct_trace_path(args, &options.output)?;
            let handle = reports.telemetry.as_ref().and_then(|t| t.handle());
            let search_paths = std::mem::take(&mut plan.search_paths);
            let (checked, staged) = stage(args, reports, *plan, options, handle.as_ref())?;
            let (index, result) =
                publish_target(reports, &workspace, staged, search_paths, &checked)?;
            let (artifact, warnings) = result
                .into_completed_artifact()
                .map_err(|error| native_error(error, &checked))?;
            let path = report_publication(args, reports, index, &checked, artifact, warnings)?;
            if let Some(artifacts) = &run_artifacts {
                artifacts.record(
                    &path,
                    output_kind(target_options.output_type),
                    target,
                    workspace,
                )?;
            }
        },
        NativeBuildOutcome::NoOutput(report) => {
            outputs(args, reports, &report)?;
            if args.mode == Mode::Meta
                && let Some(output) = &args.output
                && reports.claims.is_empty()
            {
                return Err(format!(
                    "no target was built; `-o {}` was not used",
                    output.display()
                )
                .into());
            }
        },
    }
    if let Some(artifacts) = run_artifacts {
        return Ok(CompileOutcome::Launch {
            artifact: artifacts.select()?,
            distribution,
        });
    }
    Ok(CompileOutcome::Exit(ExitCode::SUCCESS))
}

struct PublishedArtifact {
    path: PathBuf,
    kind: OutputKind,
    target: Target,
    workspace: OutputWorkspace,
    stamp: ArtifactStamp,
}

impl PublishedArtifact {
    fn is_executable(&self) -> bool {
        matches!(
            self.kind,
            OutputKind::Executable | OutputKind::PositionIndependentExecutable
        )
    }

    fn describe(&self) -> String {
        format!(
            "workspace {} ({}, {})",
            self.workspace.id.public_id(),
            self.target.name(),
            self.path.display()
        )
    }

    /// Validate the publication after the metaprogram and reports have finished.
    /// A metaprogram can replace an output outside the compiler publisher.
    fn verify(&self) -> Result<(), Error> {
        let path = self.path.display();
        let current = ArtifactStamp::read(&self.path)
            .map_err(|error| format!("cannot inspect published executable {path}: {error}"))?;
        if current != self.stamp {
            return Err(
                format!("cannot run {path}: the executable changed after publication").into(),
            );
        }
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct ArtifactStamp {
    file: (u64, u64),
    len: u64,
    modified: std::time::SystemTime,
}

impl ArtifactStamp {
    fn read(path: &Path) -> io::Result<Self> {
        let metadata = fs::metadata(path)?;
        // Permission-only changes are not data changes; the launch itself
        // diagnoses lack of execute permission.
        Ok(Self {
            file: jai_base::io::file_identity(&metadata)?,
            len: metadata.len(),
            modified: metadata.modified()?,
        })
    }
}

/// Custom link completion can outlive the publisher call. Record only outputs
/// that actually reached their final path.
#[derive(Default)]
struct RunArtifacts(Mutex<Vec<PublishedArtifact>>);

impl RunArtifacts {
    fn record(
        &self,
        path: &Path,
        kind: OutputKind,
        target: Target,
        workspace: OutputWorkspace,
    ) -> Result<(), Error> {
        let stamp = ArtifactStamp::read(path).map_err(|error| {
            format!(
                "cannot inspect published output {}: {error}",
                path.display()
            )
        })?;
        self.0.lock().unwrap().push(PublishedArtifact {
            path: path.to_owned(),
            kind,
            target,
            workspace,
            stamp,
        });
        Ok(())
    }

    fn select(self) -> Result<PublishedArtifact, Error> {
        let mut candidates = self.0.into_inner().unwrap();
        let root = candidates.iter().any(|a| a.workspace.invocation_root);
        if root {
            candidates.retain(|a| a.workspace.invocation_root);
        } else {
            candidates.retain(PublishedArtifact::is_executable);
        }
        let selected = match candidates.as_slice() {
            [] => return Err("the build produced no executable to run; use `jai build` for no-output or library builds".into()),
            [_] => candidates.pop().unwrap(),
            _ => {
                let class = if root { "invocation-root outputs" } else { "delegated executables" };
                candidates.sort_unstable_by_key(|artifact| artifact.workspace.id.public_id());
                let names: Vec<_> = candidates.iter().map(|artifact| artifact.describe()).collect();
                return Err(format!("the build produced multiple {class}: {}; use `jai build`, then run the desired executable", names.join(", ")).into());
            }
        };
        if !selected.is_executable() {
            return Err(format!("the invocation root produced a non-executable artifact: {}; use `jai build` to publish without running", selected.describe()).into());
        }
        Ok(selected)
    }
}

fn launch(
    artifact: &PublishedArtifact,
    args: &Args,
    distribution: &CompilerDistribution,
) -> Result<ExitCode, Error> {
    artifact.verify()?;
    if artifact.target == Target::Wasm64 {
        return Err(format!(
            "built wasm64 module {}, but `jai run` cannot launch WebAssembly; load it in a wasm64 host that provides the module's imports",
            artifact.path.display()
        )
        .into());
    }
    let path = artifact.path.display();
    // Give native tools the same installation root as #run, without
    // capturing it in the executable or changing loader search paths.
    let host =
        jai_link::ExecutionHost::resolve_published(&artifact.path, artifact.target, distribution)?;
    let mut command = host.command(&artifact.path);
    if artifact.target == Target::HOST
        && matches!(host, jai_link::ExecutionHost::Native)
        && distribution.layout() == jai_base::DistributionLayout::Installed
    {
        // An exec replacement keeps the same parent; a nested container
        // can reuse its PID. Match the published image and namespace too.
        let (device, inode) = artifact.stamp.file;
        #[cfg(target_os = "linux")]
        let namespace = fs::metadata("/proc/self/ns/pid").map_or(0, |ns| ns.ino());
        #[cfg(not(target_os = "linux"))]
        let namespace = 0;
        let mut origin = std::ffi::OsString::from(format!(
            "{}:{namespace}:{device}:{inode}:",
            std::process::id()
        ));
        origin.push(distribution.root());
        command.env("JAI_INTERNAL_RUN_ORIGIN", origin);
    } else {
        command.env_remove("JAI_INTERNAL_RUN_ORIGIN");
    }
    let status = command
        .args(&args.program_args)
        .status()
        .map_err(|error| format!("cannot launch {path}: {error}"))?;
    match status.code() {
        Some(code @ 0..=127) => Ok(ExitCode::from(code as u8)),
        Some(code) => Err(format!(
            "program {path} exited with status {code}, outside the supported range 0–127"
        )
        .into()),
        #[cfg(windows)]
        None => Err(format!("program {path} did not report an exit status").into()),
        #[cfg(unix)]
        None => match status.signal() {
            Some(signal) => {
                // The child owns the failure report. Its status alone cannot
                // distinguish an assertion from another breakpoint trap.
                let name = match signal {
                    2 => "SIGINT",
                    4 => "SIGILL",
                    5 => "SIGTRAP",
                    6 => "SIGABRT",
                    #[cfg(target_os = "linux")]
                    7 => "SIGBUS",
                    #[cfg(target_os = "macos")]
                    10 => "SIGBUS",
                    8 => "SIGFPE",
                    9 => "SIGKILL",
                    11 => "SIGSEGV",
                    13 => "SIGPIPE",
                    15 => "SIGTERM",
                    _ => "signal",
                };
                Err(format!("program {path} terminated by {name} ({signal})").into())
            },
            None => Err(format!("program {path} did not report an exit status").into()),
        },
    }
}

struct Claim {
    workspace: OutputWorkspace,
    path: PathBuf,
    publication: Publication,
}

/// All three states exclude competing writers. Only a published destination
/// that hasn't already been announced with `Built` needs a diagnostic note.
#[derive(PartialEq, Eq)]
enum Publication {
    Reserved,
    Published,
    Announced,
}

fn workspace_label(workspace: &OutputWorkspace) -> String {
    if workspace.name.is_empty() {
        format!("workspace {}", workspace.id.public_id())
    } else {
        format!("workspace `{}`", workspace.name)
    }
}

// A rename replaces a directory entry, not the target of a final symlink.
fn same_destination(left: &Path, right: &Path) -> io::Result<bool> {
    if left == right {
        return Ok(true);
    }
    if left.file_name() == right.file_name() {
        let parent = |path: &Path| -> io::Result<Option<(u64, u64)>> {
            let Some(parent) = path.parent() else {
                return Ok(None);
            };
            jai_base::if_present(fs::metadata(parent))?
                .as_ref()
                .map(jai_base::io::file_identity)
                .transpose()
        };
        return Ok(match parent(left)? {
            Some(id) => Some(id) == parent(right)?,
            None => false,
        });
    }
    // Ask the filesystem for the actual spelling of existing outputs on
    // potentially case-insensitive volumes. Avoid folding distinct Unix names.
    #[cfg(any(windows, target_os = "macos"))]
    if jai_base::if_present(fs::symlink_metadata(left))?.is_some_and(|m| !m.is_symlink())
        && jai_base::if_present(fs::symlink_metadata(right))?.is_some_and(|m| !m.is_symlink())
    {
        return Ok(fs::canonicalize(left)? == fs::canonicalize(right)?);
    }
    Ok(false)
}

fn check_destination(
    claims: &[Claim],
    workspace: &OutputWorkspace,
    output: &Path,
) -> Result<(), Error> {
    for claim in claims {
        if workspace.id != claim.workspace.id && same_destination(output, &claim.path)? {
            return Err(format!(
                "{} cannot write `{}`: {} already selected that output",
                workspace_label(workspace),
                output.display(),
                workspace_label(&claim.workspace)
            )
            .into());
        }
    }
    Ok(())
}

/// Interleaved workspace emissions share the invocation's report stream and
/// output policy, but each returned continuation owns only its own files.
struct Targets<'a> {
    args: &'a Args,
    run_artifacts: Option<&'a RunArtifacts>,
    telemetry: Option<jai_driver::TelemetryHandle>,
    state: Mutex<&'a mut Reports>,
}

impl<'a> jai_session::TargetPublisher<'a> for &'a Targets<'_> {
    fn emit(
        &mut self,
        workspace: OutputWorkspace,
        target: &jai_session::BuildOptions,
        native: NativeBuildPlanOutput,
    ) -> Result<jai_session::EmittedTarget<'a>, SessionError> {
        let targets = *self;
        targets.with_state(|state| targets.emit(state, workspace, target, native))
    }

    fn checked(&mut self, report: &CheckResult) -> Result<(), SessionError> {
        self.with_state(|reports| outputs(self.args, reports, report))
    }

    fn child_failed(
        &mut self,
        workspace: Option<&jai_base::DiagnosticWorkspace>,
        error: SessionError,
    ) -> SessionError {
        let result = self.with_state(|reports| match &error {
            SessionError::Check(report) => outputs(self.args, reports, report),
            _ => Ok(report_error(self.args, reports, &error, workspace)?),
        });
        match result {
            Ok(()) => SessionError::Reported,
            Err(error) => error,
        }
    }
}

impl<'a> Targets<'a> {
    fn new(
        args: &'a Args,
        reports: &'a mut Reports,
        run_artifacts: Option<&'a RunArtifacts>,
    ) -> Self {
        Self {
            args,
            run_artifacts,
            telemetry: reports.telemetry.as_ref().and_then(|t| t.handle()),
            state: Mutex::new(reports),
        }
    }

    // The session runs on the compiler stack and hands back control between
    // emission and publication. Never hold the stream across a guest turn.
    fn with_state<T>(
        &self,
        action: impl FnOnce(&mut Reports) -> Result<T, Error>,
    ) -> Result<T, SessionError> {
        let mut state = self.state.lock().unwrap();
        action(&mut state).map_err(|error| {
            let message = error.to_string();
            if let Ok(error) = error.downcast::<DriverError>()
                && let DriverError::Diagnostic(report) = *error
            {
                // Keep the native source bindings. A later guest failure must
                // neither replace this report nor print its string form again.
                developer_report(&report);
                return match state.diagnostics(
                    self.args,
                    *report.report,
                    &report.workspace_by_group,
                ) {
                    Ok(()) => SessionError::Reported,
                    Err(error) => SessionError::Entry(error.to_string()),
                };
            }
            SessionError::Entry(message)
        })
    }

    fn emit(
        &self,
        state: &mut Reports,
        workspace: OutputWorkspace,
        target: &jai_session::BuildOptions,
        native: NativeBuildPlanOutput,
    ) -> Result<jai_session::EmittedTarget<'_>, Error> {
        let args = self.args;
        let physical_target = native.frozen_target.physical();
        let output_os = native.frozen_target.language_os();
        // The guest can still name or redirect the product at PRE_WRITE.
        let hint = if target.output_executable_name.is_empty() && args.output.is_none() {
            state.cwd.join("jai_program")
        } else {
            args.workspace_output(&state.cwd, workspace.id, target, output_os)?
                .expect("output hint has a name")
        };
        let options = delivery_options(args, hint, target);
        let kind = options.output_kind;
        let (checked, staged) = stage(args, state, native, options, self.telemetry.as_ref())?;
        let (objects, runtime) = staged.objects();
        let paths = |files: &[PathBuf]| files.iter().map(|p| jai_base::path_to_bytes(p)).collect();
        let compiler_objects = paths(objects);
        let runtime_objects = paths(runtime);
        let publish = move |target: &jai_session::BuildOptions, search_paths| {
            self.with_state(|state| {
                if args.output.is_some() && !state.claims.is_empty() {
                    return Err("-o cannot be used with multiple output workspaces".into());
                }
                let output = args
                    .workspace_output(&state.cwd, workspace.id, target, output_os)?
                    .ok_or_else(|| {
                        let advice = if state.claims.is_empty() {
                            " or a name supplied with `-o`"
                        } else {
                            ""
                        };
                        format!(
                            "{} needs `output_executable_name`{advice}",
                            workspace_label(&workspace)
                        )
                    })?;
                check_destination(&state.claims, &workspace, &output)?;
                ensure_distinct_trace_path(args, &output)?;
                let staged = staged
                    .with_destination(output, &target.additional_linker_arguments)
                    .map_err(|error| native_error(error, &checked))?;
                let (index, result) =
                    publish_target(state, &workspace, staged, search_paths, &checked)?;
                let record = move |path: PathBuf| -> Result<_, Error> {
                    if let Some(artifacts) = self.run_artifacts {
                        artifacts.record(&path, kind, physical_target, workspace)?;
                    }
                    Ok(path)
                };
                Ok(match result {
                    NativeBuildResult::Completed { artifact, warnings } => {
                        let path =
                            report_publication(args, state, index, &checked, artifact, warnings)?;
                        jai_session::TargetDelivery::Published(record(path)?)
                    },
                    NativeBuildResult::AwaitLink { inputs, link } => {
                        jai_session::TargetDelivery::AwaitLink(jai_session::ExternalLink {
                            inputs,
                            finish: Box::new(move || {
                                self.with_state(|state| {
                                    let path = link
                                        .finish(|| {
                                            state.claims[index].publication = Publication::Published
                                        })
                                        .map_err(|error| native_error(error, &checked))?;
                                    record(path)
                                })
                            }),
                        })
                    },
                })
            })
        };
        Ok(jai_session::EmittedTarget {
            compiler_objects,
            runtime_objects,
            publish: Box::new(publish),
        })
    }
}

fn output_kind(kind: OutputType) -> OutputKind {
    use OutputKind as K;
    use OutputType as T;
    match kind {
        T::EXECUTABLE => K::Executable,
        T::POSITION_INDEPENDENT_EXECUTABLE => K::PositionIndependentExecutable,
        T::OBJECT_FILE | T::RELOCATABLE => K::Relocatable,
        T::STATIC_LIBRARY => K::StaticArchive,
        T::DYNAMIC_LIBRARY | T::SHARED_LIBRARY => K::SharedLibrary,
        T::BITCODE => K::LlvmBitcode,
        T::LLVM_IR => K::LlvmIr,
        T::NO_OUTPUT => unreachable!("suppressed output never reaches the publisher"),
    }
}

fn checked<T>(
    args: &Args,
    reports: &mut Reports,
    result: Result<T, SessionError>,
) -> Result<Option<T>, Error> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(SessionError::Reported) => Ok(None),
        Err(SessionError::Check(report)) => {
            outputs(args, reports, &report)?;
            Ok(None)
        },
        Err(error) => Err(error.into()),
    }
}

fn delivery_options(
    args: &Args,
    output: PathBuf,
    target: &jai_session::BuildOptions,
) -> NativeBuildOptions {
    let mut options = NativeBuildOptions::new(output);
    options.codegen_jobs = args.native.jobs;
    options.set_provider_inputs(Arc::clone(&args.config.provider_inputs));
    options.output_kind = output_kind(target.output_type);
    let common = &target.commonly_propagated;
    let llvm = &common.llvm_options;
    options.optimization_level = llvm
        .code_gen_optimization_level
        .try_into()
        .expect("validated workspace optimization level");
    options.passes.size_optimization = llvm
        .code_gen_size_level
        .try_into()
        .expect("validated workspace size level");
    options.target_system_cpu =
        args.native.cpu.clone().or_else(|| {
            (!llvm.target_system_cpu.is_empty()).then(|| llvm.target_system_cpu.clone())
        });
    options.target_system_features =
        (!llvm.target_system_features.is_empty()).then(|| llvm.target_system_features.clone());
    options.passes.function_sections = llvm.function_sections;
    options.passes.enable_tail_calls = llvm.enable_tail_calls;
    options.passes.loop_unrolling = llvm.enable_loop_unrolling;
    options.passes.slp_vectorization = llvm.enable_slp_vectorization;
    options.passes.loop_vectorization = llvm.enable_loop_vectorization;
    options.passes.reroll_loops = llvm.reroll_loops;
    options.verify_input = llvm.verify_input;
    options.passes.verify_each = llvm.verify_output;
    options.passes.merge_functions = llvm.merge_functions;
    options.passes.disable_inlining = llvm.disable_inlining;
    options.passes.disable_mem2reg = llvm.disable_mem2reg;
    options.passes.disable_redzone = common.disable_redzone;
    // LLVM validates these as process-wide, not per-workspace, options.
    options.command_line.clone_from(&llvm.command_line);
    options.output_bitcode = llvm.output_bitcode;
    options.output_bitcode_before_optimizations = llvm.output_bitcode_before_optimizations;
    options.output_llvm_ir = llvm.output_llvm_ir;
    options.output_llvm_ir_before_optimizations = llvm.output_llvm_ir_before_optimizations;
    options.keep_intermediates = llvm.output_llvm_ir
        || llvm.output_llvm_ir_before_optimizations
        || llvm.output_bitcode
        || llvm.output_bitcode_before_optimizations;
    options
        .additional_linker_arguments
        .clone_from(&target.additional_linker_arguments);
    options.external_link = common.use_custom_link_command;
    options.passes.enable_frame_pointers = common.enable_frame_pointers;
    options.poison_uninitialized = common.stack_trace
        && options.optimization_level == jai_codegen_llvm::CodeGenLevel::None
        && !args.native.no_poison_uninitialized;
    options.default_pie = !args.native.no_pie;
    options.debug_for_expansions = common.debug_for_expansions;
    options.cast_bounds_check = common.cast_bounds_check.into();
    options.arithmetic_overflow_check = common.arithmetic_overflow_check.into();
    options.array_bounds_check =
        jai_session::BuildOptions::runtime_check_enabled(common.array_bounds_check);
    options.null_pointer_check =
        jai_session::BuildOptions::runtime_check_enabled(common.null_pointer_check);
    options
}

fn ensure_distinct_trace_path(args: &Args, output: &Path) -> Result<(), Error> {
    if let Some(trace) = &args.trace
        && same_destination(&std::path::absolute(trace)?, output)?
    {
        return Err("trace path must differ from the build output".into());
    }
    Ok(())
}

fn prepare_emission<'a>(
    args: &Args,
    reports: &mut Reports,
    native: NativeBuildPlanOutput,
    options: &mut NativeBuildOptions,
    telemetry: Option<&'a jai_driver::TelemetryHandle>,
) -> Result<(CheckResult, PreparedNativeOutput, NativeEmissionContext<'a>), Error> {
    // A metaprogram can change the target or supply its own CPU after
    // argument parsing. Validate the effective pair before staging files.
    let physical = native.frozen_target.physical();
    if let Some(name) = options.target_system_cpu.as_deref()
        && (args.native.cpu.is_none() || physical != args.config.target)
    {
        cpu::validate(physical, name)?;
    }
    use jai_codegen_llvm::DebugFormat;
    use jai_engine::DebugInfoType;
    options.debug_format = match native.debug_info {
        DebugInfoType::NONE => None,
        DebugInfoType::DWARF => Some(DebugFormat::Dwarf),
        DebugInfoType::CODEVIEW => Some(DebugFormat::CodeView),
        DebugInfoType::DEFAULT => {
            unreachable!("native build plan resolves DEFAULT before lowering")
        },
    };
    let (checked, prepared) = prepare_output(native);
    outputs(args, reports, &checked)?;
    let mut context = NativeEmissionContext::default();
    context.telemetry = telemetry;
    if let Some(inputs) = &args.config.protected_sources {
        context.protect_sources(inputs.clone());
    }
    Ok((checked, prepared, context))
}

fn stage<'a>(
    args: &Args,
    reports: &mut Reports,
    native: NativeBuildPlanOutput,
    mut options: NativeBuildOptions,
    telemetry: Option<&'a jai_driver::TelemetryHandle>,
) -> Result<(CheckResult, StagedNative<'a>), Error> {
    let (checked, prepared, context) =
        prepare_emission(args, reports, native, &mut options, telemetry)?;
    let staged = stage_certified_native(prepared, options, context)
        .map_err(|error| native_error(error, &checked))?;
    Ok((checked, staged))
}

/// Reserve successful handoffs and keep a committed destination even if
/// cleanup fails. Claims are append-only: other workspaces can publish while
/// this one waits for the guest's link acknowledgment.
fn publish_target(
    reports: &mut Reports,
    workspace: &OutputWorkspace,
    staged: StagedNative<'_>,
    search_paths: Vec<PathBuf>,
    checked: &CheckResult,
) -> Result<(usize, NativeBuildResult), DriverError> {
    let index = reports.claims.len();
    let mut claim = Claim {
        workspace: workspace.clone(),
        path: staged.destination().to_owned(),
        publication: Publication::Reserved,
    };
    let result = staged.publish(search_paths, &mut || {
        claim.publication = Publication::Published
    });
    if result.is_ok() || claim.publication == Publication::Published {
        reports.claims.push(claim);
    }
    result
        .map(|result| (index, result))
        .map_err(|error| native_error(error, checked))
}

fn report_publication(
    args: &Args,
    reports: &mut Reports,
    index: usize,
    checked: &CheckResult,
    artifact: jai_driver::NativeBuildArtifact,
    notices: Vec<jai_driver::DriverDiagnostic>,
) -> Result<PathBuf, Error> {
    let path = artifact.output;
    for mut notice in notices {
        reports::bind_native_sources(checked, &mut notice);
        reports.diagnostics(args, *notice.report, &notice.workspace_by_group)?;
    }
    if !args.quiet && !args.jsonl {
        let mut stderr = io::stderr().lock();
        let display = |path: &Path| jai_base::path_display(&jai_base::path_to_string(path));
        let write_report = || {
            writeln!(stderr, "Built {}", display(&path))?;
            if let Some(database) = artifact.debug_database {
                writeln!(stderr, "Debug symbols: {}", display(&database))?;
            }
            if let Some(library) = artifact.import_library {
                writeln!(stderr, "Import library: {}", display(&library))?;
            }
            for source in artifact.debug_sources {
                writeln!(stderr, "Debug source: {}", display(&source.path))?;
            }
            stderr.flush()
        };
        match write_report() {
            Ok(()) => reports.claims[index].publication = Publication::Announced,
            Err(error) if error.kind() == io::ErrorKind::BrokenPipe => {},
            Err(error) => return Err(error.into()),
        }
    }
    Ok(path)
}

fn prepare_output(native: NativeBuildPlanOutput) -> (CheckResult, PreparedNativeOutput) {
    (native.checked, PreparedNativeOutput {
        certified: native.certified,
        frozen_target: native.frozen_target,
        startup_plan: match native.startup_plan {
            StartupPlan::NoEntry => None,
            StartupPlan::MissingRuntime => Some(DriverNativeStartupPlan::MissingRuntime),
            StartupPlan::Direct => Some(DriverNativeStartupPlan::Direct),
            StartupPlan::AuthoredC => Some(DriverNativeStartupPlan::AuthoredC),
            StartupPlan::RuntimeSupport => Some(DriverNativeStartupPlan::RuntimeSupport),
        },
        libraries: native.libraries,
        debug_origins: native.debug_origins,
    })
}

fn native_error(error: DriverError, checked: &CheckResult) -> DriverError {
    let mut report = error.into_diagnostic_report();
    reports::bind_native_sources(checked, &mut report);
    DriverError::Diagnostic(report)
}

fn developer_report(report: &jai_driver::DriverDiagnostic) {
    let Some(path) = std::env::var_os("RJAI_DEVELOPER_ICE_REPORT") else {
        return;
    };
    if let Err(error) = write_developer_ice_report(&report.report, Some(Path::new(&path))) {
        let _printed = writeln!(
            io::stderr().lock(),
            "jai: cannot save private compiler error report: {}",
            error.kind()
        );
    }
}

fn outputs(args: &Args, reports: &mut Reports, report: &CheckResult) -> Result<(), Error> {
    if let Some(diagnostics) = report.diagnostic_report() {
        let workspaces = vec![report.workspace.clone(); diagnostics.groups().len()];
        reports.diagnostics(args, diagnostics, &workspaces)?;
    }
    reports.checked(args, report)?;
    if let Some(dot) = report.dependency_dot() {
        reports.write_stdout(dot.as_bytes())?;
    }
    Ok(())
}

fn use_color_mode(mode: options::Color) -> bool {
    match mode {
        options::Color::Always => true,
        options::Color::Never => false,
        options::Color::Auto => {
            io::stderr().is_terminal()
                && std::env::var_os("NO_COLOR").is_none_or(|value| value.is_empty())
                && std::env::var_os("TERM").is_none_or(|value| value != "dumb")
        },
    }
}

#[test]
fn jobs_reach_checking_and_native_delivery_only_when_explicit() {
    for (flags, limit) in [
        (&[][..], None),
        (&["-j", "1"], Some(1)),
        (&["--jobs", "2"], Some(2)),
    ] {
        let argv = ["jai", "main.jai"]
            .iter()
            .chain(flags)
            .map(std::ffi::OsString::from)
            .collect();
        let Invocation::Compile(args) = parse(argv).unwrap() else {
            panic!("expected a build")
        };
        let options = delivery_options(
            &args,
            PathBuf::from("main"),
            &jai_session::BuildOptions::default(),
        );
        assert_eq!(options.codegen_jobs.map(std::num::NonZeroU8::get), limit);
        if let Some(limit) = limit {
            assert_eq!(args.config.jobs.get(), limit);
        }
    }
}
