//! Invocation parsing, argument channels and workspace output path policy.

use std::ffi::OsString;
use std::num::NonZeroU8;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use jai_semantic_model::TargetOs;
use jai_session::doc::Query;
use jai_session::{BuildOptions, OutputType, SessionConfig, Target, WorkspaceId};

const ROOT: &str = "RJAI — Jai compiler

Usage: jai FILE.jai ... [options]            Same as jai build
       jai build FILE.jai ... [options]      Build one workspace by default
       jai run FILE.jai ... [options]        Build and run an executable
       jai check FILE.jai [options]          Check without native output
       jai inspect VIEW FILE.jai [SELECTOR]  See jai help inspect for each view
       jai eval CODE [options]               Run trusted code at compile time
       jai meta BUILD.jai [options]          Run a build metaprogram
       jai -meta NAME [FILE.jai ...]         Select a custom metaprogram
       jai doc [MODULE[.NAME]]               Browse exported declarations
       jai doc [MODULE] --search TEXT        Find exported names
       jai help [COMMAND]                    Command reference
       jai help build                        Toolchain and native debugging
       jai help check                        Static checks and suppression

  jai main.jai                               Build main (main.exe on Windows)
  jai run main.jai -- input.txt              Pass input.txt to the program
  jai main.jai --release -o app              Optimize without runtime checks

Keep bin/, modules/ and lib/ together. Add bin/ to PATH or use bin/jai.
Commands come first. Use a .jai file, not stdin. Even check may run code.
Use ./ for filenames starting with - or +. Compiler paths start where you
invoke jai. The default build, check and inspect start compile-time code
in the first file's directory. The launched program inherits that directory.
";
pub(crate) const DOC_SYNOPSIS: &str = "jai doc [MODULE[.NAME]] [options]
       jai doc [MODULE] --search TEXT [options]";
const DOC: &str = "List modules and their directory submodules, show one module's parameters and
exports, or look up a name. Read source and literal #loads without running
code. Show all #if branches, not compile-time generated declarations. Include
exports of bare #import,file and #import,dir in export scope with no supplied
arguments. Named imports are documented at their own modules.
Look up a struct, union or enum by name to see its full source definition.

  jai doc Basic.print
  jai doc Compiler.Build_Options
  jai doc Hash_Table
  jai doc --search temporary
  jai doc String --search split

  --search TEXT                     Find exported names (ASCII case-insensitive)
  --modules-dir, -import_dir DIR    Add a module directory (repeatable)
  --color MODE, --color=MODE        Diagnostic color: auto, always or never
  --no-color, -no_color             Same as --color never

With --search, omit MODULE to search all modules. Exact names come first, then
name prefixes, then word prefixes (shorter names first), then other substring
matches. Output is plain text.
Search flag directories in order, then ./modules, then the installed modules
(JAI_MODULES_DIR replaces this last root).
";
const BUILD: &str = "Usage: jai build FILE.jai ... [options] [-- ARG ...]
       jai FILE.jai ... [options] [-- ARG ...]
       jai build -meta NAME [FILE.jai ...] [options] [-- ARG ...]

The default build adds files in order to one workspace. The first file sets
its working directory and output name: src/app.jai builds src/app on Linux
and macOS, src/app.exe on Windows or src/app.wasm for wasm64. A script with
#run and no main may finish without producing a file. Command-line paths
start where you invoked jai.

  jai build main.jai
  jai build main.jai --target wasm64
  jai main.jai +Autorun
  jai main.jai - fast --- meta Build    Use your Build.jai metaprogram
";
const RUN: &str = "Usage: jai run FILE.jai ... [options] [-- ARG ...]
       jai run -meta NAME [FILE.jai ...] [options] [-- ARG ...]

Build and run the entry's executable. If the entry publishes no output,
run the sole executable built by its other workspaces. Use jai build for
libraries or builds without an executable. Do not combine run with +Autorun.
By default, compile-time code and the program start in the first file's
directory. Arguments after -- pass through unchanged: in the example below,
the program looks for input.txt in src/. Use -no_cwd for the invoking directory.

  jai run src/main.jai -- input.txt
  jai run main.jai - fast --- -q -- input.txt

Run native outputs only, except linux-arm64 on Linux x86-64 via QEMU.
Install qemu-aarch64 or set JAI_QEMU_AARCH64 for that case.
Hosted programs need an AArch64 glibc guest sysroot. Set JAI_AARCH64_SYSROOT
to select it explicitly.
Build wasm64 modules with `jai build`, then load them in a wasm64 host
that provides their required imports.
Child exit codes 0 to 127 pass through. Other codes, signals and launch
failures return 1 with a diagnostic.
";
const INSPECT: &str = "Usage: jai inspect layout FILE.jai [TYPE] [options]
       jai inspect expand FILE.jai [options]
       jai inspect asm|ir FILE.jai PROC[:NUMBER] [options]
       jai inspect asm FILE.jai --jsonl-v1 [options]

Check one entry. Compile-time code runs in the entry's directory and writes
to stderr. Reports use stdout; diagnostics use stderr unless JSON Lines are
requested. No link or launch.

  layout  Size, alignment, offsets, holes and 64-byte lines. Default: program
          aggregates. Name a type across modules or use Context for additions.
  expand  Admitted #insert text, add_build_string and polymorphs, even on
          check errors. Locations refer to generators or template declarations.
  asm     Target assembly of an emitted procedure. Use --release to optimize.
  ir      LLVM IR after passes. For either code view, choose among overloads
          or instances by the number listed on ambiguity, e.g. append:2.
          If optimization removes a procedure, inspect its caller instead.

  jai inspect layout game.jai Context
  jai inspect asm math.jai dot --target linux-arm64 --release
";
const CHECK: &str = "Usage: jai check FILE.jai [options] [-- ARG ...]

Check demanded declarations without native output. Compile-time code may
run in the entry's directory. Unused declarations and independent file-scope
work can remain unchecked. Use jai build to validate the program entry
point and link the executable.

  jai check main.jai -- input.dat
  jai check main.jai -check format_string=error

Static checks (-check NAME=MODE)
  Defaults: warning for program files (including #load), off for imports.
  Append @NoCheck(NAME) to a procedure to suppress one check, or @NoCheck
  to suppress all static checks there.
";

fn check_list(text: &mut String) {
    use std::fmt::Write;

    use jai_session::checks::CheckHost;
    for (host, title) in [
        (
            CheckHost::Observer,
            "Stock Check module (skipped by -no_check)",
        ),
        (
            CheckHost::Compiler,
            "Compiler (still active with -no_check)",
        ),
    ] {
        writeln!(text, "\n{title}").unwrap();
        for &check in host.checks() {
            writeln!(text, "  {:26}{}", check.name(), check.description()).unwrap();
        }
    }
}

const EVAL: &str = r#"Usage: jai eval CODE [options] [-- ARG ...]

Run one quoted argument as #run in the compile-time VM. No native output.
Use trusted code only: imports and loaded files can run host code too.
An expression prints its value and inferred type via Basic. End statements
with ; or wrap them in { } to run them without printing a result.
A leading if, for or while also selects statements.

  jai eval 'size_of(string)' --target wasm64
  jai eval -i Math 'sin(PI / 4)'
  jai eval --load types.jai 'size_of(Packet)'
  jai eval 'x := 6; print("%\n", x * 7);'
"#;
const EVAL_OPTIONS: &str = "
Evaluation only (eval)
  --import, -i NAME                 Import a module (repeatable; Basic included)
  --load FILE                       Add a program file (repeatable)
";
const META: &str = "Usage: jai meta BUILD.jai [options] [-- ARG ...]
       jai -meta NAME [FILE.jai ...] [options] [-- ARG ...]

Run the build file's compile-time code and write any outputs it requests.
This does not launch main. With -meta NAME, that metaprogram runs instead;
it can read input filenames with compiler_get_source_files. Use ./Build.jai
for an explicit path or --- import_dir DIR meta Build to search DIR by name.
Only the default build automatically applies setup code and plugins.

  jai meta build.jai -- fast
  jai main.jai - fast --- meta Build    Use your Build.jai metaprogram
";
const CHANNELS: &str = "
Arguments (after the source)
  - ARG ...       Pass build arguments up to --- or --
  ---             Resume compiler options; also accepts help and import_dir DIR
";
const PLUGINS: &str = "  --- meta NAME   Select a metaprogram, as with -meta NAME
  +NAME ARG ...   Plugin arguments end at -, ---, -- or the next plugin.
                  Even --quiet goes to the plugin unless you first use ---.
                  The default build ignores +NAME inside - or -- arguments.

  +Autorun runs the host build and takes no arguments. Put compiler flags
  after --- as in: jai main.jai +Autorun --- --release
  +Check NAME=MODE sets a check level and replaces automatic Check.
";
const COMMON: &str = "
Compilation
  --modules-dir, -import_dir DIR    Add a module directory (repeatable)
  --target, -target TARGET          Default: compiler host. Choose linux-x64,
                                    linux-arm64, windows-x64 or windows-arm64
                                    (MSVC), macos-x64, macos-arm64 or wasm64.
                                    Aliases: x86_64 for x64, aarch64 for arm64.
  --jobs, -j N                      Maximum workers per operation, 1 to 255
  --ctfe-instructions N             Limit compile-time VM instructions
  --ctfe-timeout-ms N               Compile-time VM deadline in milliseconds
                                    from invocation (both limits off by default)
  -check NAME=MODE                  Set a static check to off, warning or error
  -no_check                         Skip automatic Check, not runtime checks
  -no_check_bindings                Compatibility no-op
  -no_dce                           Also check unused imported declarations

  JAI_CHECK_UNUSED=1 checks unused nested procedures and types in concrete
  program code for direct check, build, run and file assembly. It does not
  force imports.

  Default builds, jai check and file assembly run Check. Checking foreign
  bindings loads target libraries into the compiler; only an explicit call
  to Check's check_foreign_bindings does this.

  Module search: flag order, then modules/ beside the entry (in the current
  directory for eval), then installed modules (JAI_MODULES_DIR overrides this
  last root). Each tries Name/module.jai, Name.jai, then Name. Checking uses
  up to 16 logical CPUs by default.
";
const OUTPUT: &str = "  The last output name wins. For Linux ARM64 cross builds,
  JAI_AARCH64_CROSS_PREFIX selects the GNU toolchain prefix
  (default: aarch64-linux-gnu-).
  For Linux x64 cross builds, set JAI_LINUX_X64_SYSROOT to the target sysroot.
  JAI_LLD selects the GNU linker (ld.lld), not the wasm linker.
  JAI_LLD_LINK selects the COFF linker (lld-link).
  JAI_LLVM_AR selects the archiver. LIBCLANG_PATH selects the libclang
  shared library for Bindings_Generator.

  --output, -o, -exe NAME           Set an exact output name or path
  --output-path, -output_path DIR   Base directory for relative output names
  -meta NAME                        Select a metaprogram by name or path
  -plug NAME, -plugin NAME          Aliases for +NAME
  -llvm, --llvm, -x64               Compatibility no-ops; use --target

In a default build without --output-path, -o app writes beside the first
source; -o ./app writes where you invoked jai.
-o adds no suffix. A workspace executable name without an extension gains
.exe for Windows or .wasm for wasm64 if append_executable_filename_extension
is set. Both run and +Autorun keep the executable.
";
const SETUP: &str = "
Default build only (build and run)
  -add SOURCE                       Add Jai source text to the build
  -run CODE                         Execute setup code at compile time

  A custom metaprogram receives the files as inputs; only the default build
  automatically applies -add, -run and plugins.
  Relative directives (#load in -add, #import,file in -run) use the initial
  build directory: the first file's directory unless you specify -no_cwd.
";
const DEFAULTS: &str = "
Code generation (build, run, meta and inspect)
  Default: debug info, stack traces and runtime checks, no optimization.
  Linux x64 defaults to -target-cpu x86-64-v2.

  -target-cpu CPU                   LLVM CPU; native requires host architecture
  --release, -release               Optimize; turn off debug info, stack traces
                                    and compiler-inserted runtime checks
  -release_debug, -optimized_debug  Optimize with debug info
  -g                                Emit debug info
  -no_debug_info                    Omit debug info and frame pointers; keep
                                    checks, stack traces and optimization
  -overflow MODE, -overflow=MODE    Integer overflow: warn (default), fatal
                                    or wrap (release); last setting wins
  -no_pie                           Opt out of default PIE on hosted Linux
  -no_poison_uninitialized          Skip 0xAA fill of --- locals up to 4096
                                    bytes for the entire invocation

  Only unoptimized builds with stack traces fill uninitialized locals.

  Runtime checks cover bounds, casts, overflow, math and null pointers.
  Turning them off does not disable Basic assertions, compile-time checks
  or the crash signal handler. Last debug setting wins. Neither -g nor
  -release_debug restores checks or stack traces disabled earlier.
";
const MESSAGES: &str = "
Messages and timing
  --quiet, -q, -quiet               Hide build notices, not output or timings
  --color MODE, --color=MODE        auto (default), always or never
  --no-color, -no_color             Same as --color never
  -msvc_format                      path(line,column), no color or excerpts
  --timings                         Phase timings on stderr
                                    comptime_vm: foreground interpreter slices,
                                    including resumes; overlaps comptime.
  --timings=top                     Also rank #run, #modify, checks and
                                    polymorphic instantiations per workspace
  --trace FILE                      Create a new Perfetto/Chrome JSON trace
                                    with task names in args.label

  Checking may stop after 16 errors.
";
const REPORTS: &str = "
Reports (choose one; stdout, not with run, doc, eval or inspect)
  --dump-deps                       Named dependency graph (DOT)
  --diagnostics-jsonl-v1            Diagnostics as JSON Lines, including full
                                    source bytes for files and their origins

  Both send compile-time output to stderr.
  In JSON, join source_ref to reference within each report. Ranges are
  zero-based byte offsets, end exclusive. Ignore unknown fields.
";
const HELP: &str = "
Help and version
  --help, -h, -help, -?             Show help for this command
  --version, -V, -version           Show compiler version

Status: 0 success, 1 failure, 2 usage error. Explicit compile-time exits
and run's child pass through statuses 0 to 127; see jai help run.
";
const DEBUGGING: &str = r#"
Native debugging
  Linux and macOS: jai build main.jai -o app
    Jai formatters: jai-gdb ./app or jai-lldb ./app (Python-enabled debugger)
    Source builds: crates/jai_driver/debugger/
  Windows: jai build main.jai -o app.exe
    Debug symbols: app.pdb beside app.exe
  Generated source: keep the .jai-source-* directories listed at build time.
  A debugger may show the wrong return value, even for a single bool.
  Inspect the caller's variable after assignment for the value.
  Array bounds hooks: __array_bounds_check_fail
                      __array_bounds_check_fail_wide (u64, s128, u128 indices)

Basic memory diagnostics (independent of runtime checks)
  #import "Basic"()(MEMORY_DEBUGGER = true);
  report_memory_leaks() lists outstanding tracked allocations on stdout.
  TEMP_ALLOCATOR_POISON_FREED_MEMORY stamps released temporary storage.
  TEMP_ALLOCATOR_OVERWRITE_MEMORY stamps allocations and releases.
  The default heap quarantine checks freed blocks at eviction and exit.
  Unmapping_Allocator.get_unmapping_allocator() guards the 16-byte aligned end.

  Live view: call memory_visualizer_per_frame_update() each frame.
  DIR = installed modules directory
    jai run "DIR/Protocol_For_Memory_Visualization/viewer.jai" --output-path .
"#;

pub(crate) fn help(topic: Option<Mode>) -> String {
    let mut text = match topic {
        None => ROOT,
        Some(Mode::Check) => CHECK,
        Some(Mode::Inspect(())) => INSPECT,
        Some(Mode::Eval(())) => EVAL,
        Some(Mode::Build) => BUILD,
        Some(Mode::Run) => RUN,
        Some(Mode::Meta) => META,
        Some(Mode::Doc(())) => return format!("Usage: {DOC_SYNOPSIS}\n\n{DOC}{HELP}"),
    }
    .to_owned();
    if matches!(topic, Some(Mode::Build | Mode::Run)) {
        text.push_str(if cfg!(target_os = "macos") {
            "\nNative builds need Xcode Command Line Tools and upstream LLVM 20+ with\n\
             libLLVM.dylib and ld64.lld. Put LLVM's bin directory on PATH.\n"
        } else if cfg!(windows) {
            "\nNative builds need MSVC Build Tools, the Windows SDK and LLVM 20+ with\n\
             LLVM-C.dll and lld-link. Use Developer PowerShell for your architecture.\n"
        } else if cfg!(feature = "static-llvm") {
            "\nNative builds need a C toolchain. This compiler includes LLVM.\n"
        } else {
            "\nNative builds need a C toolchain, shared LLVM 20+ and matching LLD.\n"
        });
    }
    if topic == Some(Mode::Check) {
        check_list(&mut text);
    }
    if topic.is_none() {
        text.push_str("\nModule documentation (jai doc)\n  --search TEXT                     Find exported names\n");
    }
    text.push_str(CHANNELS);
    text.push_str(match topic {
        None => "  -- ARG ...      For run, pass the rest to the program; else to build code\n",
        Some(Mode::Run) => "  -- ARG ...      Give all remaining arguments to the program\n",
        _ => "  -- ARG ...      Give all remaining arguments to compile-time code\n",
    });
    if topic.is_none_or(|m| Modes::Output.includes(m)) {
        text.push_str(PLUGINS);
    }
    if topic.is_none_or(|m| Modes::Eval.includes(m)) {
        text.push_str(EVAL_OPTIONS);
    }
    text.push_str(COMMON);
    if topic.is_none_or(|m| Modes::File.includes(m) && m != Mode::Meta) {
        text.push_str("\n  -no_cwd                           Stay in the invoking directory\n");
    }
    if topic.is_none_or(|m| Modes::Output.includes(m)) {
        text.push_str(if topic.is_none() {
            "\nBuild, run and meta\n"
        } else {
            "\nOutput and target\n"
        });
        text.push_str(OUTPUT);
        if topic == Some(Mode::Meta) {
            text.push_str(
                "  -no_cwd                           Accepted; meta already keeps the directory\n",
            );
        } else {
            text.push_str(SETUP);
        }
    }
    if topic.is_none_or(|m| Modes::Codegen.includes(m)) {
        text.push_str(DEFAULTS);
    }
    text.push_str(MESSAGES);
    if topic.is_none_or(|m| Modes::Inspect.includes(m)) {
        text.push_str("\nFile assembly (jai inspect asm without a procedure)\n  --jsonl-v1                        Diagnostics then source-linked assembly\n                                    as JSON Lines; use -g after --release\n");
    }
    if topic.is_none_or(|m| Modes::Report.includes(m)) {
        text.push_str(REPORTS);
    }
    text.push_str(HELP);
    if topic == Some(Mode::Build) {
        text.push_str(DEBUGGING);
    }
    text
}

/// Help and flag recognition need only the command. A parsed invocation
/// carries each command’s inputs exclusively on its own variant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mode<E = (), I = (), D = ()> {
    Doc(D),
    Inspect(I),
    Eval(E),
    Check,
    Build,
    Run,
    Meta,
}

pub(crate) enum Invocation {
    Doc {
        query: Query,
        roots: Vec<PathBuf>,
        color: Color,
    },
    Help(Option<Mode>),
    Version,
    Compile(Box<Args>),
}

#[derive(Default)]
pub(crate) struct NativePolicy {
    pub(crate) jobs: Option<NonZeroU8>,
    pub(crate) cpu: Option<String>,
    pub(crate) no_poison_uninitialized: bool,
    pub(crate) no_pie: bool,
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) enum Color {
    #[default]
    Auto,
    Always,
    Never,
}

enum InspectView {
    Layout,
    Expand,
    Code(jai_codegen_llvm::ProcedureFormat),
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Inspection {
    Layout(Option<String>),
    Expand,
    Code(
        jai_codegen_llvm::ProcedureFormat,
        Option<jai_session::ProcedureSelector>,
    ),
}
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Eval {
    pub text: String,
    pub inputs: Vec<jai_session::EvalInput>,
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Timings {
    Totals,
    Top,
}

pub(crate) struct Args {
    pub(crate) mode: Mode<Box<Eval>, Box<Inspection>, std::convert::Infallible>,
    pub(crate) output: Option<PathBuf>,
    pub(crate) output_dir: Option<PathBuf>,
    pub(crate) program_args: Vec<OsString>,
    pub(crate) config: SessionConfig,
    pub(crate) native: NativePolicy,
    pub(crate) quiet: bool,
    pub(crate) color: Color,
    pub(crate) jsonl: bool,
    pub(crate) msvc_format: bool,
    pub(crate) absolute_diagnostic_paths: bool,
    pub(crate) no_cwd: bool,
    pub(crate) setup_sources: Vec<super::setup::Operand>,
    pub(crate) setup_source: Option<Arc<[u8]>>,
    pub(crate) automatic_check: bool,
    pub(crate) meta_file: Option<PathBuf>,
    pub(crate) meta_dirs: Vec<usize>,
    pub(crate) timings: Option<Timings>,
    pub(crate) trace: Option<PathBuf>,
    pub(crate) missing_dirs: Vec<PathBuf>,
}

impl Args {
    pub(crate) fn plugins(&self) -> &[Vec<u8>] {
        self.config.arguments.plugin_tokens()
    }

    pub(crate) fn anchor_sources(&mut self, cwd: &Path) {
        for file in Arc::make_mut(&mut self.config.arguments)
            .source_files
            .iter_mut()
            .flatten()
        {
            *file = jai_base::path_to_bytes(&cwd.join(jai_base::path_from_bytes(file)));
        }
    }

    pub(crate) fn sources(&self) -> impl ExactSizeIterator<Item = PathBuf> {
        self.config
            .arguments
            .source_files
            .as_deref()
            .expect("CLI sets the invocation files")
            .iter()
            .map(|bytes| jai_base::path_from_bytes(bytes))
    }

    pub(crate) fn entry(&self) -> PathBuf {
        self.sources()
            .next()
            .or_else(|| self.meta_file.clone())
            .expect("validated entry or metaprogram")
    }

    pub(crate) fn file_assembly(&self) -> bool {
        matches!(&self.mode, Mode::Inspect(query) if matches!(**query, Inspection::Code(_, None)))
    }

    pub(crate) fn default_build(&self) -> bool {
        self.meta_file.is_none() && self.mode != Mode::Meta
    }

    fn default_name(&self) -> PathBuf {
        PathBuf::from(self.entry().file_stem().expect("validated Jai entry"))
    }

    /// Bare output names in a default build go beside the first source.
    pub(crate) fn entry_output(&self) -> PathBuf {
        let name = self.output.clone().unwrap_or_else(|| {
            let mut name = self.default_name();
            apply_extension(
                &mut name,
                self.config.target.os(),
                OutputType::EXECUTABLE,
                true,
                true,
            );
            name
        });
        if let Some(dir) = &self.output_dir {
            dir.join(name)
        } else if self.default_build() && name.components().count() == 1 {
            self.entry()
                .parent()
                .expect("validated Jai entry")
                .join(name)
        } else {
            name
        }
    }

    /// Resolve both direct and guest outputs against the original invocation.
    /// Workspace-relative paths use the initial build directory, not a later
    /// directory selected by compile-time code.
    pub(crate) fn workspace_output(
        &self,
        cwd: &Path,
        id: WorkspaceId,
        target: &BuildOptions,
        os: TargetOs,
    ) -> std::io::Result<Option<PathBuf>> {
        if self.output.is_some() {
            return Ok(Some(cwd.join(self.entry_output())));
        }
        let default = target.output_executable_name.is_empty();
        let mut name = if !default {
            jai_base::io::try_path_from_bytes(&target.output_executable_name)?
        } else if id == WorkspaceId::BUILD {
            self.default_name()
        } else {
            return Ok(None);
        };
        apply_extension(
            &mut name,
            os,
            target.output_type,
            target.append_executable_filename_extension,
            default,
        );
        let directory = if let Some(dir) = &self.output_dir {
            cwd.join(dir)
        } else if id == WorkspaceId::BUILD && target.output_path.is_empty() {
            cwd.join(self.entry().parent().expect("validated Jai entry"))
        } else {
            let entry = self.entry();
            let base = if self.default_build() && !self.no_cwd {
                entry.parent().expect("validated Jai entry")
            } else {
                Path::new("")
            };
            cwd.join(base)
                .join(jai_base::io::try_path_from_bytes(&target.output_path)?)
        };
        Ok(Some(directory.join(name)))
    }
}

// Only a derived stem can contain dots that aren't an explicit extension.
// Use the frozen workspace OS: a custom linker can request COFF bytes
// without changing the Linux naming convention its metaprogram consumes.
fn apply_extension(
    name: &mut PathBuf,
    os: TargetOs,
    kind: OutputType,
    append: bool,
    derived: bool,
) {
    use OutputType as T;
    let extension = match kind {
        T::DYNAMIC_LIBRARY | T::SHARED_LIBRARY => match os {
            TargetOs::Linux => "so",
            TargetOs::Macos => "dylib",
            TargetOs::Windows => "dll",
            TargetOs::Wasm => "wasm",
        },
        _ if !append || (!derived && name.extension().is_some()) => return,
        T::EXECUTABLE | T::POSITION_INDEPENDENT_EXECUTABLE => match os {
            TargetOs::Windows => "exe",
            TargetOs::Wasm => "wasm",
            _ => return,
        },
        T::OBJECT_FILE | T::RELOCATABLE => {
            if os == TargetOs::Windows {
                "obj"
            } else {
                "o"
            }
        },
        T::STATIC_LIBRARY => {
            if os == TargetOs::Windows {
                "lib"
            } else {
                "a"
            }
        },
        _ => return,
    };
    if derived
        || !name.extension().is_some_and(|ext| {
            ext == extension || (os == TargetOs::Windows && ext.eq_ignore_ascii_case(extension))
        })
    {
        name.add_extension(extension);
    }
}

impl Mode {
    fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "doc" => Self::Doc(()),
            "check" => Self::Check,
            "inspect" => Self::Inspect(()),
            "eval" => Self::Eval(()),
            "build" => Self::Build,
            "run" => Self::Run,
            "meta" => Self::Meta,
            _ => return None,
        })
    }

    fn name(self) -> &'static str {
        match self {
            Self::Doc(()) => "doc",
            Self::Check => "check",
            Self::Inspect(()) => "inspect",
            Self::Eval(()) => "eval",
            Self::Build => "build",
            Self::Run => "run",
            Self::Meta => "meta",
        }
    }
}

// Generate exact recognition and the suggestion/help inventory from the
// same spellings. Operand and channel handling stays in the parser below.
macro_rules! flags {
    ($($flag:ident: $modes:ident, $($name:literal)|+;)*) => {
        #[derive(Clone, Copy, PartialEq, Eq)]
        enum Flag { $($flag,)* }
        impl Flag {
            const SPELLINGS: &'static [(&'static str, Self)] = &[$($(($name, Self::$flag),)+)*];
            fn parse(name: &str) -> Option<Self> {
                match name { $($($name)|+ => Some(Self::$flag),)* _ => None }
            }
            fn modes(self) -> Modes {
                match self { $(Self::$flag => Modes::$modes,)* }
            }
        }
    };
}

#[derive(Clone, Copy)]
enum Modes {
    Doc,
    Compile,
    File,
    Codegen,
    Eval,
    Inspect,
    All,
    Output,
    Setup,
    Report,
}

impl Modes {
    fn includes(self, mode: Mode) -> bool {
        match self {
            Self::Doc => mode == Mode::Doc(()),
            Self::All => true,
            _ if mode == Mode::Doc(()) => false,
            Self::Compile => true,
            Self::File => mode != Mode::Eval(()),
            Self::Output => matches!(mode, Mode::Build | Mode::Run | Mode::Meta),
            Self::Codegen => !matches!(mode, Mode::Check | Mode::Eval(())),
            Self::Eval => mode == Mode::Eval(()),
            Self::Inspect => mode == Mode::Inspect(()),
            Self::Setup => matches!(mode, Mode::Build | Mode::Run),
            Self::Report => !matches!(mode, Mode::Run | Mode::Eval(()) | Mode::Inspect(())),
        }
    }
}

flags! {
    Search: Doc, "--search";
    Help: All, "--help" | "-h" | "-help" | "-?";
    Version: All, "--version" | "-version" | "-V";
    Import: Eval, "--import" | "-i";
    Load: Eval, "--load";
    Plugin: Output, "-plug" | "-plugin";
    Modules: All, "--modules-dir" | "-import_dir";
    Target: Compile, "--target" | "-target";
    Jobs: Compile, "--jobs" | "-j";
    CtfeInstructions: Compile, "--ctfe-instructions";
    CtfeTimeout: Compile, "--ctfe-timeout-ms";
    StaticCheck: Compile, "-check";
    NoCheck: Compile, "-no_check";
    NoCheckBindings: Compile, "-no_check_bindings";
    NoDce: Compile, "-no_dce";
    Output: Output, "-o" | "-exe" | "--output";
    OutputDir: Output, "-output_path" | "--output-path";
    Meta: Output, "-meta";
    NoCwd: File, "-no_cwd";
    Cpu: Codegen, "-target-cpu";
    Compatibility: Output, "-x64" | "-llvm" | "--llvm";
    Add: Setup, "-add";
    Run: Setup, "-run";
    Debug: Codegen, "-g";
    NoDebugInfo: Codegen, "-no_debug_info";
    Overflow: Codegen, "-overflow";
    NoPie: Codegen, "-no_pie";
    NoPoison: Codegen, "-no_poison_uninitialized";
    Release: Codegen, "-release" | "--release";
    OptimizedDebug: Codegen, "-optimized_debug" | "-release_debug";
    Quiet: Compile, "-quiet" | "--quiet" | "-q";
    NoColor: All, "-no_color" | "--no-color";
    Color: All, "--color";
    Msvc: Compile, "-msvc_format";
    Timings: Compile, "--timings";
    Trace: Compile, "--trace";
    DumpDeps: Report, "--dump-deps";
    AssemblyJsonl: Inspect, "--jsonl-v1";
    Jsonl: Report, "--diagnostics-jsonl-v1";
}

#[cold]
fn unknown_option(mode: Mode, word: &str, has_entry: bool) -> String {
    if let Some((name, value)) = word.split_once('=')
        && let Some(flag) = Flag::parse(name)
        && flag.modes().includes(mode)
        && matches!(
            flag,
            Flag::Plugin
                | Flag::Search
                | Flag::Import
                | Flag::Load
                | Flag::Modules
                | Flag::Target
                | Flag::StaticCheck
                | Flag::Jobs
                | Flag::CtfeInstructions
                | Flag::CtfeTimeout
                | Flag::Output
                | Flag::OutputDir
                | Flag::Meta
                | Flag::Cpu
                | Flag::Add
                | Flag::Run
                | Flag::Trace
        )
    {
        return format!("use `{name} {value}` (separate the value with a space)");
    }
    let mut near = Flag::SPELLINGS
        .iter()
        .filter(|(candidate, flag)| flag.modes().includes(mode) && one_edit(word, candidate));
    if let (Some((name, _)), None) = (near.next(), near.next()) {
        format!("unknown option `{word}`; did you mean `{name}`?")
    } else if has_entry && mode == Mode::Run {
        format!("unknown option `{word}`; put program arguments after `--`")
    } else {
        format!("unknown option `{word}`")
    }
}

fn integer_value<T: std::str::FromStr>(
    raw: &std::ffi::OsStr,
    option: &str,
    expected: &str,
) -> Result<T, String> {
    if let Some(value) = raw.to_str() {
        if let Ok(integer) = value.parse() {
            return Ok(integer);
        }
        if Flag::parse(value).is_some() {
            return Err(format!("`{option}` requires {expected} before `{value}`"));
        }
    }
    Err(format!(
        "`{option}` requires {expected}, not `{}`",
        raw.to_string_lossy()
    ))
}

#[cold]
fn unknown_command(word: &str, topic: bool) -> String {
    let kind = if topic { "help topic" } else { "command" };
    let hint = if word == "version" {
        "use `jai --version`".into()
    } else if let Some(name) = [
        "check", "build", "meta", "run", "eval", "inspect", "doc", "help",
    ]
    .into_iter()
    .find(|name| (!topic || *name != "help") && one_edit(word, name))
    {
        format!("did you mean `{name}`?")
    } else {
        "expected `build`, `run`, `check`, `eval`, `inspect`, `doc` or `meta`".into()
    };
    format!("unknown {kind} `{word}`; {hint}")
}

fn plugin_start(arg: &std::ffi::OsStr) -> bool {
    arg.as_encoded_bytes().starts_with(b"+")
        || arg.to_str().and_then(Flag::parse) == Some(Flag::Plugin)
}

#[derive(Debug, Default)]
pub(crate) struct UsageError {
    pub message: String,
    pub color: Color,
    pub msvc: bool,
    pub command: Option<Mode>,
}

pub(crate) fn parse(input: Vec<OsString>) -> Result<Invocation, UsageError> {
    let mut usage = UsageError::default();
    parse_inner(&input, &mut usage).map_err(|message| UsageError { message, ..usage })
}

fn parse_inner(input: &[OsString], usage: &mut UsageError) -> Result<Invocation, String> {
    let mut items = input.iter().skip(1).peekable();
    let first = *items.peek().ok_or("expected a .jai file or a command")?;
    if first == "help" {
        items.next();
        let topic = match items.next() {
            None => None,
            Some(value) if value.to_str().and_then(Flag::parse) == Some(Flag::Help) => None,
            Some(value) => Some(
                value
                    .to_str()
                    .and_then(Mode::parse)
                    .ok_or_else(|| unknown_command(&value.to_string_lossy(), true))?,
            ),
        };
        if items.next().is_some() {
            return Err("`jai help` takes at most one command".into());
        }
        return Ok(Invocation::Help(topic));
    }
    let command = first.to_str().and_then(Mode::parse);
    usage.command = command;
    if command.is_some() {
        items.next();
    } else if let Some(word) = first.to_str()
        && !word.is_empty()
        && word.bytes().all(|c| c.is_ascii_alphabetic())
    {
        return Err(unknown_command(word, false));
    }
    let mode = command.unwrap_or(Mode::Build);
    let mut doc_name = None;
    let mut doc_search = None;
    let mut view = None;
    let mut selector = None;
    let mut developer = false;
    let mut eval_inputs = Vec::new();
    let mut eval_text = None;
    let mut setup_sources = Vec::new();
    let mut automatic_check = true;
    let mut plugins = Vec::new();
    let mut meta_file = None;
    let mut meta_dirs = Vec::new();
    let mut compiler_end = input.len();
    let mut output = None;
    let mut output_dir = None;
    let mut sources: Vec<&Path> = Vec::new();
    let mut program_args = Vec::new();
    let mut build_args = false;
    let mut quiet = false;
    let mut jsonl = false;
    let mut missing_dirs = Vec::new();
    let mut no_cwd = false;
    let mut timings = None;
    let mut trace = None;
    let mut native = NativePolicy::default();
    let mut config = SessionConfig::default();
    let arguments = Arc::make_mut(&mut config.arguments);
    let mut literals = Vec::new();
    while let Some(arg) = items.next() {
        let option = arg.to_str().unwrap_or_default();
        if mode == Mode::Doc(()) && (matches!(option, "-" | "--") || plugin_start(arg)) {
            return Err("`jai doc` takes no build or program arguments".into());
        }
        match option {
            "---" => {
                developer = true;
                continue;
            },
            "help" if developer => return Ok(Invocation::Help(command)),
            "--" if mode == Mode::Run => {
                compiler_end = input.len() - items.len() - 1;
                program_args.extend(items.cloned());
                break;
            },
            "-" | "--" => {
                let final_tail = option == "--";
                build_args |= !final_tail;
                if mode == Mode::Meta
                    && let Some(entry) = sources.first()
                    && (!final_tail || arguments.compile_time.is_empty())
                {
                    arguments.compile_time.push(jai_base::path_to_bytes(entry));
                    arguments.compile_time.push(option.as_bytes().to_vec());
                }
                let start = literals.len();
                while items
                    .peek()
                    .is_some_and(|s| final_tail || (*s != "---" && *s != "--"))
                {
                    literals.push(items.next().unwrap().as_encoded_bytes().to_vec());
                }
                arguments.compile_time.extend_from_slice(&literals[start..]);
                continue;
            },
            _ if plugin_start(arg) => {
                if !Modes::Output.includes(mode) {
                    return Err("build plugins require `build`, `run` or `meta`".into());
                }
                let name = if let Some(name) = arg.as_encoded_bytes().strip_prefix(b"+") {
                    name
                } else {
                    items
                        .next()
                        .ok_or_else(|| format!("`{option}` requires a plugin name"))?
                        .as_encoded_bytes()
                };
                if name.is_empty() {
                    return Err("expected a plugin name".into());
                }
                plugins.push([b"+", name].concat());
                while items
                    .peek()
                    .is_some_and(|s| *s != "---" && *s != "--" && *s != "-" && !plugin_start(s))
                {
                    plugins.push(items.next().unwrap().as_encoded_bytes().to_vec());
                }
                continue;
            },
            // Some Process.run_command callers send one empty slot instead of
            // omitting optional compiler flags. It is not a source path.
            _ if arg.is_empty() => continue,
            _ => {},
        }
        let flag = match option {
            "import_dir" if developer => Some(Flag::Modules),
            "meta" if developer => Some(Flag::Meta),
            opt if opt.starts_with("--timings=") => Some(Flag::Timings),
            opt if opt.starts_with("-overflow=") => Some(Flag::Overflow),
            opt if opt.starts_with("--color=") => Some(Flag::Color),
            _ => Flag::parse(option),
        };
        let Some(flag) = flag else {
            // Unary minus can begin CODE (-42, -x). A second dash-prefixed
            // word or a known option with an attached value is still a flag.
            if mode == Mode::Eval(())
                && !arg.as_encoded_bytes().starts_with(b"--")
                && !(eval_text.is_some() && arg.as_encoded_bytes().starts_with(b"-"))
                && !option.split_once('=').is_some_and(|(name, value)| {
                    !value.starts_with('=') && Flag::parse(name).is_some()
                })
            {
                let code = arg.to_str().ok_or("`jai eval` requires UTF-8 code")?;
                if eval_text.replace(code).is_some() {
                    return Err(
                        "`jai eval` takes one argument of Jai code; quote it as a single string"
                            .into(),
                    );
                }
                continue;
            }
            if arg.as_encoded_bytes().starts_with(b"-") {
                return Err(unknown_option(
                    mode,
                    &arg.to_string_lossy(),
                    !sources.is_empty(),
                ));
            }
            if mode == Mode::Inspect(()) {
                let index = input.len() - items.len() - 1;
                if view.is_none() {
                    use jai_codegen_llvm::ProcedureFormat;
                    let kind =
                        match option {
                            "layout" => InspectView::Layout,
                            "expand" => InspectView::Expand,
                            "asm" => InspectView::Code(ProcedureFormat::Assembly),
                            "ir" => InspectView::Code(ProcedureFormat::Ir),
                            _ => return Err(
                                "expected `layout`, `expand`, `asm` or `ir` after `jai inspect`"
                                    .into(),
                            ),
                        };
                    view = Some((index, kind));
                    continue;
                }
                if !sources.is_empty() {
                    if selector.is_some() {
                        return Err("unexpected extra inspect operand".into());
                    }
                    selector = Some((
                        index,
                        arg.to_str().ok_or("expected a UTF-8 name")?.to_owned(),
                    ));
                    continue;
                }
            }
            if mode == Mode::Doc(()) {
                let name = arg
                    .to_str()
                    .ok_or("expected a UTF-8 module or declaration name")?;
                if doc_name.replace(name).is_some() {
                    return Err("`jai doc` takes at most one module or declaration name".into());
                }
                continue;
            }
            if !sources.is_empty() && !matches!(mode, Mode::Build | Mode::Run) {
                return Err(format!("`jai {}` takes one .jai file", mode.name()));
            }
            sources.push(Path::new(arg));
            continue;
        };
        if !flag.modes().includes(mode) {
            if mode == Mode::Inspect(()) {
                return Err(format!("`{option}` cannot be used with `jai inspect`"));
            }
            return Err(match flag.modes() {
                Modes::Inspect => format!("`{option}` requires `jai inspect asm`"),
                Modes::Doc => format!("`{option}` requires `jai doc`"),
                _ if mode == Mode::Doc(()) => format!("`{option}` cannot be used with `jai doc`"),
                Modes::Eval => format!("`{option}` requires `jai eval`"),
                Modes::Report => {
                    format!(
                        "`{option}` cannot be used with `jai {}`: the program owns stdout",
                        mode.name()
                    )
                },
                Modes::Setup => format!("`{option}` requires `jai build` or `jai run`"),
                _ if mode == Mode::Eval(()) => {
                    format!("`{option}` is a build option; remove it from `jai eval`")
                },
                _ if flag == Flag::Meta => {
                    "`jai check` does not run a metaprogram; remove `-meta` or `--- meta`".into()
                },
                _ => format!("`{option}` is a build option; remove it from `jai check`"),
            });
        }
        arguments.system.push(arg.as_encoded_bytes().to_vec());
        let mut value = || {
            let value = items
                .next()
                .ok_or_else(|| format!("`{option}` requires a value"))?;
            if value.is_empty() && !matches!(flag, Flag::Add | Flag::Run) {
                let expected = match flag {
                    Flag::Output => "output name or path",
                    Flag::Modules | Flag::OutputDir => "directory",
                    Flag::Trace => "file path",
                    Flag::Meta => "metaprogram name or path",
                    Flag::Cpu => "CPU name",
                    _ => "value",
                };
                return Err(format!("`{option}` requires a nonempty {expected}"));
            }
            arguments.system.push(value.as_encoded_bytes().to_vec());
            Ok(value)
        };
        match flag {
            Flag::Help => return Ok(Invocation::Help(command)),
            Flag::Version => return Ok(Invocation::Version),
            Flag::Search => {
                if doc_search.is_some() {
                    return Err("`--search` may be specified only once".into());
                }
                doc_search = Some(value()?.to_str().ok_or("expected UTF-8 search text")?);
            },
            Flag::Import => eval_inputs.push(jai_session::EvalInput::Import(value()?.clone())),
            Flag::Load => eval_inputs.push(jai_session::EvalInput::Load(value()?.into())),
            Flag::Plugin => unreachable!("plugin channel consumed above"),
            Flag::Output => output = Some(PathBuf::from(value()?)),
            Flag::OutputDir => output_dir = Some(PathBuf::from(value()?)),
            Flag::Msvc => usage.msvc = true,
            Flag::NoCwd => no_cwd = true,
            Flag::Quiet => quiet = true,
            Flag::NoColor => usage.color = Color::Never,
            Flag::Color => {
                let name = if let Some(name) = option.strip_prefix("--color=") {
                    Some(name)
                } else {
                    value()?.to_str()
                };
                usage.color = match name {
                    Some("auto") => Color::Auto,
                    Some("always") => Color::Always,
                    Some("never") => Color::Never,
                    _ => return Err("`--color` requires `auto`, `always`, or `never`".into()),
                }
            },
            Flag::Jsonl | Flag::AssemblyJsonl => jsonl = true,
            Flag::Meta => meta_file = Some(PathBuf::from(value()?)),
            Flag::Modules => {
                let dir = PathBuf::from(value()?);
                match std::fs::metadata(&dir) {
                    Ok(m) if m.is_dir() => {},
                    Ok(_) => {
                        return Err(format!(
                            "`{option}` expects a directory, not the file `{}`",
                            dir.display()
                        ));
                    },
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                        if dir.to_str().and_then(Flag::parse).is_some() {
                            return Err(format!(
                                "`{option}` requires a directory before `{}`",
                                dir.display()
                            ));
                        }
                        missing_dirs.push(dir.clone());
                    },
                    Err(e) => {
                        return Err(format!(
                            "cannot inspect module directory `{}`: {e}",
                            dir.display()
                        ));
                    },
                }
                if developer && option == "import_dir" {
                    meta_dirs.push(config.module_dirs.len());
                }
                config.module_dirs.push(dir);
            },
            Flag::Target => {
                let target = value()?;
                config.target = target.to_str().and_then(Target::from_name).ok_or_else(|| format!(
                    "unsupported target `{}`; expected `linux-x64`, `linux-arm64`, `windows-x64`, `windows-arm64`, `macos-x64`, `macos-arm64` or `wasm64`",
                    target.to_string_lossy()
                ))?;
            },
            Flag::CtfeInstructions | Flag::CtfeTimeout => {
                let limit = integer_value(value()?, option, "a nonnegative integer")?;
                if flag == Flag::CtfeInstructions {
                    config.ctfe.max_instructions = Some(limit);
                } else {
                    config.ctfe.deadline = Some(
                        std::time::Instant::now()
                            .checked_add(std::time::Duration::from_millis(limit))
                            .ok_or("`--ctfe-timeout-ms` is too large")?,
                    );
                }
            },
            Flag::Jobs => {
                native.jobs = Some(integer_value::<NonZeroU8>(
                    value()?,
                    option,
                    "an integer from 1 to 255",
                )?);
            },
            Flag::Cpu => {
                let cpu = value()?
                    .to_str()
                    .ok_or("`-target-cpu` requires a UTF-8 CPU name")?;
                native.cpu = Some(cpu.to_owned());
            },
            Flag::Add | Flag::Run => {
                let bytes = value()?.as_encoded_bytes();
                let argument = arguments.system.len() - 1;
                let runs = &mut arguments.run_strings;
                setup_sources.push(if flag == Flag::Run {
                    runs.push(bytes.to_vec());
                    super::setup::Operand::run(argument, runs.len())
                } else {
                    super::setup::Operand::add(argument, setup_sources.len() + 1 - runs.len())
                });
            },
            Flag::Compatibility => {},
            Flag::NoPie => native.no_pie = true,
            Flag::NoPoison => native.no_poison_uninitialized = true,
            Flag::Overflow => {
                use jai_engine::FatalityCheck;
                let name = if let Some(name) = option.strip_prefix("-overflow=") {
                    Some(name)
                } else {
                    value()?.to_str()
                };
                config.arithmetic_overflow_check = Some(match name {
                    Some("fatal") => FatalityCheck::FATAL,
                    Some("warn") => FatalityCheck::NONFATAL,
                    Some("wrap") => FatalityCheck::OFF,
                    _ => return Err("`-overflow` requires `warn`, `fatal`, or `wrap`".into()),
                });
            },
            Flag::Debug => config.native_debug = true,
            Flag::NoDebugInfo => config.native_debug = false,
            Flag::Release => {
                config.optimize = true;
                config.native_debug = false;
                config.stack_trace = false;
                config.arithmetic_overflow_check = None;
                config.disable_runtime_checks = true;
            },
            Flag::OptimizedDebug => {
                config.optimize = true;
                config.native_debug = true;
            },
            Flag::NoCheck => automatic_check = false,
            Flag::NoCheckBindings => {},
            Flag::StaticCheck => {
                use jai_session::checks::{Check, CheckMode};
                let (name, mode) = value()?
                    .to_str()
                    .and_then(|s| s.split_once('='))
                    .ok_or("-check expects name=off|warning|error")?;
                let check = Check::named(name)?;
                let mode = match mode {
                    "off" => CheckMode::Off,
                    "warning" => CheckMode::Warning,
                    "error" => CheckMode::Error,
                    _ => return Err("-check expects name=off|warning|error".into()),
                };
                config.checks.set(check, mode, false);
            },
            Flag::NoDce => config.eager_modules = true,
            Flag::Timings => {
                timings = Some(match option {
                    "--timings" => Timings::Totals,
                    "--timings=top" => Timings::Top,
                    _ => {
                        return Err(format!(
                            "unknown option `{option}`; use `--timings` or `--timings=top`"
                        ));
                    },
                })
            },
            Flag::Trace if trace.is_some() => {
                return Err("`--trace` may be specified only once".into());
            },
            Flag::Trace => trace = Some(PathBuf::from(value()?)),
            Flag::DumpDeps => config.dump_deps = true,
        }
    }
    let selector_index = selector.as_ref().map(|(index, _)| *index);
    if sources.is_empty() && meta_file.is_none() && !matches!(mode, Mode::Eval(()) | Mode::Doc(()))
    {
        let command = mode.name();
        return Err(if let Some(plugin) = plugins.first() {
            let plugin = String::from_utf8_lossy(plugin);
            format!(
                "missing .jai file before `{plugin}`; put the source first: `jai {command} main.jai {plugin}`"
            )
        } else if build_args {
            "expected a .jai file; `-` starts build arguments, not stdin".into()
        } else {
            format!("`jai {command}` requires a .jai file")
        });
    }
    arguments.set_build_arguments(plugins, literals);
    for path in &sources {
        if path.extension().is_none_or(|ext| ext != "jai") {
            return Err(format!("entry `{}` is not a .jai file", path.display()));
        }
    }
    if mode == Mode::Meta && arguments.compile_time.is_empty() {
        let entry = sources
            .first()
            .copied()
            .or(meta_file.as_deref())
            .expect("validated metaprogram");
        arguments.compile_time.push(jai_base::path_to_bytes(entry));
    }
    // Decide once on the user's operands, before anchoring for a project chdir.
    // A module name selected by -meta is not a relative source path.
    let mut operands = sources
        .iter()
        .copied()
        .chain(
            meta_file
                .as_deref()
                .filter(|name| super::setup::is_meta_path(name)),
        )
        .chain(eval_inputs.iter().filter_map(|input| match input {
            jai_session::EvalInput::Load(file) => Some(file.as_path()),
            jai_session::EvalInput::Import(_) => None,
        }));
    let absolute_diagnostic_paths =
        operands.next().is_some_and(Path::is_absolute) && operands.all(Path::is_absolute);
    arguments.source_files = Some(sources.into_iter().map(jai_base::path_to_bytes).collect());
    if let Some(name) = native.cpu.as_deref() {
        super::cpu::validate(config.target, name)?;
    }
    if jsonl && config.dump_deps {
        return Err("`--diagnostics-jsonl-v1` and `--dump-deps` both own stdout".into());
    }
    config.jobs = native.jobs.unwrap_or_else(SessionConfig::default_jobs);
    config.timing_mode = if trace.is_some() || timings == Some(Timings::Top) {
        jai_session::TimingMode::Trace
    } else if timings.is_some() {
        jai_session::TimingMode::Totals
    } else {
        jai_session::TimingMode::Off
    };
    // CTFE sees the compiler invocation, not the clean driver's routing verb
    // or the runtime argv. `meta` retains its existing metaprogram view.
    arguments.top_level = input[..compiler_end]
        .iter()
        .enumerate()
        .filter(|(index, _)| *index != 1 || command.is_none() || mode == Mode::Meta)
        .filter(|(index, _)| {
            Some(*index) != selector_index && view.as_ref().is_none_or(|(i, _)| i != index)
        })
        .map(|(_, value)| value.as_encoded_bytes().to_vec())
        .collect();
    let mode = match mode {
        Mode::Doc(()) => {
            if let Some(dir) = missing_dirs.first() {
                return Err(format!(
                    "module search directory `{}` does not exist",
                    dir.display()
                ));
            }
            let query = match (doc_name, doc_search) {
                (name, Some(text)) => Query::Search {
                    module: name.map(str::to_owned),
                    text: text.to_owned(),
                },
                (Some(operand), None) => {
                    let (name, symbol) = operand
                        .split_once('.')
                        .map_or((operand, None), |(name, symbol)| (name, Some(symbol)));
                    if name.is_empty() || symbol.is_some_and(|s| s.is_empty() || s.contains('.')) {
                        return Err("expected MODULE or MODULE.NAME".into());
                    }
                    Query::Module {
                        name: name.to_owned(),
                        symbol: symbol.map(str::to_owned),
                    }
                },
                (None, None) => Query::Modules,
            };
            return Ok(Invocation::Doc {
                query,
                roots: config.module_dirs,
                color: usage.color,
            });
        },
        Mode::Inspect(()) => {
            let selector = selector.map(|(_, name)| name);
            let (_, kind) = view.expect("inspect consumes a view before its required file");
            Mode::Inspect(Box::new(match kind {
                InspectView::Code(jai_codegen_llvm::ProcedureFormat::Assembly)
                    if jsonl && selector.is_none() =>
                {
                    if !config.native_debug {
                        return Err("source-linked assembly requires debug info; put `-g` after `--release`".into());
                    }
                    Inspection::Code(jai_codegen_llvm::ProcedureFormat::Assembly, None)
                },
                _ if jsonl => {
                    return Err(
                        "use `--jsonl-v1` with `jai inspect asm FILE.jai` and no procedure name"
                            .into(),
                    );
                },
                InspectView::Layout => Inspection::Layout(selector),
                InspectView::Expand if selector.is_none() => Inspection::Expand,
                InspectView::Expand => {
                    return Err("`jai inspect expand` takes one .jai file".into());
                },
                InspectView::Code(format) => {
                    let name = selector.ok_or("expected a procedure name after the .jai file")?;
                    Inspection::Code(format, Some(name.parse()?))
                },
            }))
        },
        Mode::Check => Mode::Check,
        Mode::Build => Mode::Build,
        Mode::Run => Mode::Run,
        Mode::Meta => Mode::Meta,
        Mode::Eval(()) => Mode::Eval(Box::new(Eval {
            text: eval_text
                .filter(|s| !s.trim().is_empty())
                .ok_or("`jai eval` requires an expression or statements")?
                .to_owned(),
            inputs: eval_inputs,
        })),
    };
    Ok(Invocation::Compile(Box::new(Args {
        mode,
        output,
        output_dir,
        program_args,
        config,
        native,
        quiet,
        color: usage.color,
        jsonl,
        msvc_format: usage.msvc,
        absolute_diagnostic_paths,
        missing_dirs,
        no_cwd,
        setup_sources,
        automatic_check,
        setup_source: None,
        meta_file,
        meta_dirs,
        timings,
        trace,
    })))
}

// Suggest one typo (including a transposition), never reinterpret a source path.
pub(super) fn one_edit(word: &str, name: &str) -> bool {
    let (a, b) = (word.as_bytes(), name.as_bytes());
    let i = a.iter().zip(b).take_while(|(x, y)| x == y).count();
    match (a.len(), b.len()) {
        (x, y) if x + 1 == y => a[i..] == b[i + 1..],
        (x, y) if y + 1 == x => a[i + 1..] == b[i..],
        (x, y) if x == y && i < x => {
            a[i + 1..] == b[i + 1..]
                || (i + 1 < x && a[i] == b[i + 1] && a[i + 1] == b[i] && a[i + 2..] == b[i + 2..])
        },
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn compile(command: &str) -> Box<Args> {
        let Invocation::Compile(args) =
            parse(command.split_whitespace().map(OsString::from).collect()).unwrap()
        else {
            panic!("expected a compilation");
        };
        args
    }

    #[test]
    fn build_output_uses_workspace_choices_unless_explicitly_overridden() {
        let target = BuildOptions {
            output_executable_name: b"custom".to_vec(),
            output_path: b"bin".to_vec(),
            ..Default::default()
        };
        for (flags, expected) in [
            ("", "project/bin/custom"),
            ("-no_cwd", "bin/custom"),
            ("-o explicit", "project/explicit"),
            ("-o nested/app", "nested/app"),
            ("-output_path dest", "dest/custom"),
            ("-output_path dest -o explicit", "dest/explicit"),
            ("-output_path dest -o /absolute", "/absolute"),
        ] {
            let args = compile(&format!("jai project/app.jai helper.jai {flags}"));
            let cwd = Path::new("/invocation");
            assert_eq!(
                args.workspace_output(cwd, WorkspaceId::BUILD, &target, TargetOs::Linux)
                    .unwrap()
                    .unwrap(),
                cwd.join(expected),
                "{flags}"
            );
        }
    }

    #[test]
    fn workspace_names_follow_the_target_os_and_preserve_explicit_paths() {
        use OutputType as T;
        let cwd = Path::new("invocation");
        for (alias, target, suffix) in [
            ("windows-x64", Target::WindowsX64, ".exe"),
            ("windows-arm64", Target::WindowsArm64, ".exe"),
            ("windows-aarch64", Target::WindowsArm64, ".exe"),
            ("macos-x64", Target::MacosX64, ""),
            ("macos-arm64", Target::MacosArm64, ""),
            ("linux-x64", Target::LinuxX64, ""),
            ("linux-aarch64", Target::LinuxArm64, ""),
            ("wasm64", Target::Wasm64, ".wasm"),
        ] {
            let args = compile(&format!("jai src/foo.bar.jai --target {alias}"));
            assert_eq!(args.config.target, target);
            assert_eq!(
                args.entry_output(),
                Path::new(&format!("src/foo.bar{suffix}"))
            );
        }
        let args = compile("jai src/main.jai --target wasm64");
        for (target, kind, expected) in [
            (Target::WindowsX64, T::EXECUTABLE, "main.exe"),
            (Target::WindowsX64, T::OBJECT_FILE, "main.obj"),
            (Target::WindowsX64, T::STATIC_LIBRARY, "main.lib"),
            (Target::WindowsX64, T::DYNAMIC_LIBRARY, "main.dll"),
            (Target::MacosX64, T::SHARED_LIBRARY, "main.dylib"),
            (Target::MacosArm64, T::STATIC_LIBRARY, "main.a"),
            (Target::LinuxArm64, T::OBJECT_FILE, "main.o"),
        ] {
            let options = BuildOptions {
                output_type: kind,
                ..Default::default()
            };
            assert_eq!(
                args.workspace_output(cwd, WorkspaceId::BUILD, &options, target.os())
                    .unwrap()
                    .unwrap(),
                cwd.join("src").join(expected)
            );
        }
        for (name, append, expected) in [
            ("custom", false, "custom"),
            ("other.bin", true, "other.bin"),
            ("custom", true, "custom.exe"),
        ] {
            let options = BuildOptions {
                output_executable_name: name.as_bytes().to_vec(),
                append_executable_filename_extension: append,
                ..Default::default()
            };
            assert_eq!(
                args.workspace_output(cwd, WorkspaceId::BUILD, &options, TargetOs::Windows)
                    .unwrap()
                    .unwrap(),
                cwd.join("src").join(expected)
            );
        }
        let explicit = compile("jai main.jai --target windows-x64 -o exact");
        assert_eq!(explicit.entry_output(), Path::new("exact"));
    }

    #[test]
    fn reject_invalid_guest_output_bytes() {
        let args = compile("jai main.jai");
        let reject = |invalid: &[u8]| {
            for opts in [
                BuildOptions {
                    output_path: invalid.to_vec(),
                    ..Default::default()
                },
                BuildOptions {
                    output_executable_name: invalid.to_vec(),
                    ..Default::default()
                },
            ] {
                assert_eq!(
                    args.workspace_output(
                        Path::new("."),
                        WorkspaceId::BUILD,
                        &opts,
                        Target::HOST.os()
                    )
                    .unwrap_err()
                    .kind(),
                    std::io::ErrorKind::InvalidInput
                );
            }
        };
        reject(b"a\0b");
        #[cfg(windows)]
        reject(b"\xff");
    }

    #[test]
    fn build_sources_stay_separate_from_options_and_tails() {
        for command in [
            "jai a.jai -q b.jai - tail.jai",
            "jai build a.jai -q b.jai -- tail.jai",
        ] {
            let args = compile(command);
            assert!(args.sources().eq([Path::new("a.jai"), Path::new("b.jai")]));
            assert_eq!(args.config.arguments.system, [b"-q".to_vec()]);
            assert_eq!(args.config.arguments.user(), [b"tail.jai".to_vec()]);
        }
        for command in [
            "jai a.jai b.txt",
            "jai check a.jai b.jai",
            "jai meta a.jai b.jai",
        ] {
            assert!(parse(command.split_whitespace().map(OsString::from).collect()).is_err());
        }
    }

    #[test]
    fn developer_meta_accepts_metaprogram_arguments() {
        let args = compile("jai --- meta Build - release");
        assert_eq!(args.meta_file.as_deref(), Some(Path::new("Build")));
        assert_eq!(args.config.arguments.user(), [b"release".to_vec()]);
    }

    #[test]
    fn developer_import_accepts_plugins() {
        let args = compile("jai --- import_dir extra main.jai +Check --quiet - release");
        assert_eq!(args.config.module_dirs, [PathBuf::from("extra")]);
        assert_eq!(args.entry(), Path::new("main.jai"));
        assert_eq!(args.plugins(), [b"+Check".to_vec(), b"--quiet".to_vec()]);
        assert!(!args.quiet);
    }

    #[test]
    fn autorun_ends_at_build_arguments_literal_tails_and_other_plugins() {
        let args = compile("jai main.jai +Autorun - build-arg -- --quiet");
        assert_eq!(args.plugins(), [b"+Autorun".to_vec()]);
        assert!(!args.quiet);
        let args = compile("jai main.jai -plug Autorun -- --quiet");
        assert_eq!(args.plugins(), [b"+Autorun".to_vec()]);
        assert!(!args.quiet);
        let args = compile("jai main.jai -plugin Autorun +Check format_string=error");
        assert_eq!(args.plugins(), [
            b"+Autorun".to_vec(),
            b"+Check".to_vec(),
            b"format_string=error".to_vec()
        ]);
    }

    #[test]
    fn aliases_preserve_channels_and_raw_invocation() {
        let args = compile(
            "jai run main.jai -meta Build -plug Audit strict -plugin More --quiet --- -msvc_format -no_cwd -- -plugin",
        );
        assert_eq!(args.meta_file.as_deref(), Some(Path::new("Build")));
        assert!(args.no_cwd && args.msvc_format && !args.quiet);
        assert_eq!(args.program_args, [OsString::from("-plugin")]);
        assert_eq!(
            args.plugins(),
            compile("jai main.jai +Audit strict +More --quiet").plugins()
        );
        assert_eq!(args.config.arguments.user(), args.plugins());
        assert!(
            args.config
                .arguments
                .top_level
                .iter()
                .any(|a| a == b"-plug")
        );
        assert!(compile("jai check main.jai -msvc_format").msvc_format);
    }

    #[test]
    fn build_aliases_require_an_operand_and_a_build() {
        for flag in ["-plugin", "-plug", "-meta"] {
            for command in [
                format!("jai main.jai {flag}"),
                format!("jai check main.jai {flag} Name"),
            ] {
                assert!(parse(command.split_whitespace().map(OsString::from).collect()).is_err());
            }
        }
    }
}

#[test]
fn help_covers_exactly_the_available_options_in_eighty_columns() {
    use jai_base::HashSet;
    for topic in [
        None,
        Some(Mode::Check),
        Some(Mode::Inspect(())),
        Some(Mode::Eval(())),
        Some(Mode::Build),
        Some(Mode::Run),
        Some(Mode::Meta),
        Some(Mode::Doc(())),
    ] {
        let page = help(topic);
        assert_eq!(
            page.contains("Native builds need"),
            matches!(topic, Some(Mode::Build | Mode::Run)),
            "{topic:?}"
        );
        for block in page.split("\n\n") {
            let mut column = None;
            for line in block.lines() {
                assert!(line.chars().count() <= 80, "{topic:?}: {line}");
                // Ignore leading indentation; two or more spaces separate columns.
                if let Some((_, description)) = line.trim_start().split_once("  ") {
                    let start = line.len() - description.trim_start().len();
                    assert_eq!(*column.get_or_insert(start), start, "{topic:?}: {line}");
                }
            }
        }
        let listed = page
            .lines()
            .filter(|line| line.starts_with("  -"))
            .flat_map(|line| line.get(..36).unwrap_or(line).split_ascii_whitespace())
            .filter(|word| word.starts_with('-') && !matches!(*word, "-" | "--" | "---"))
            .map(|word| word.trim_end_matches(',').split('=').next().unwrap())
            .collect::<HashSet<_>>();
        let expected = Flag::SPELLINGS
            .iter()
            .filter(|(_, flag)| topic.is_none_or(|m| flag.modes().includes(m)))
            .map(|(name, _)| *name)
            .collect::<HashSet<_>>();
        assert_eq!(listed, expected, "{topic:?}");
    }
}
