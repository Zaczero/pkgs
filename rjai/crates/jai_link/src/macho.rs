//! Final macOS images. LLD's Darwin driver takes SDK metadata and libSystem
//! directly; neither host compiler flags nor ELF startup objects belong here.

mod dsym;
mod raw;
use std::ffi::OsString;
use std::path::{Path, PathBuf};

pub use dsym::link_dsym;
use jai_semantic_model::Target;

use crate::{LinkControl, LinkError, LinkPlan, LinkPlanError, OutputKind, RuntimeLinkInputs};

struct Sdk {
    root: PathBuf,
    version: String,
}

impl Sdk {
    fn discover(control: LinkControl<'_>) -> Result<Self, LinkError> {
        control.check_admission()?;
        let requested = std::env::var_os("SDKROOT").filter(|value| !value.is_empty());
        let root = match requested {
            Some(path) if Path::new(&path).is_absolute() => PathBuf::from(path),
            name => sdk_path(name, control)?,
        };
        Self::read(root)
    }

    fn read(root: PathBuf) -> Result<Self, LinkError> {
        let path = root.join("SDKSettings.json");
        let failure = |message: String| LinkError::Driver {
            operation: "read macOS SDK settings",
            message: format!("{}: {message}; set SDKROOT to a macOS SDK", path.display()),
        };
        let contents = std::fs::read(&path).map_err(|error| failure(error.to_string()))?;
        let settings: serde_json::Value =
            serde_json::from_slice(&contents).map_err(|error| failure(error.to_string()))?;
        if !settings["CanonicalName"]
            .as_str()
            .is_some_and(|name| name.starts_with("macosx"))
        {
            return Err(failure("expected a macosx CanonicalName".into()));
        }
        let version = settings["Version"]
            .as_str()
            .filter(|version| {
                let mut fields = version.split('.');
                fields
                    .next()
                    .is_some_and(|major| major.parse::<u16>().is_ok_and(|value| value != 0))
                    && fields.clone().count() <= 2
                    && fields.all(|field| field.parse::<u8>().is_ok())
            })
            .ok_or_else(|| failure("missing or invalid Version".into()))?;
        Ok(Self {
            root,
            version: version.into(),
        })
    }
}

#[cfg(target_os = "macos")]
fn sdk_path(name: Option<OsString>, control: LinkControl<'_>) -> Result<PathBuf, LinkError> {
    use std::os::unix::ffi::OsStrExt;

    use crate::invocation::{invoke_captured_tool, require_success};

    let tool = Path::new("/usr/bin/xcrun");
    let args = [
        "--sdk".into(),
        name.unwrap_or_else(|| "macosx".into()),
        "--show-sdk-path".into(),
    ];
    invoke_captured_tool(tool, &args, control, |output| {
        require_success(tool, &args, &output, None)?;
        let bytes = output.stdout.strip_suffix(b"\n").unwrap_or(&output.stdout);
        let path = Path::new(std::ffi::OsStr::from_bytes(bytes));
        if !path.is_absolute() {
            return Err(LinkError::Target(format!(
                "xcrun did not return an absolute macOS SDK path: {path:?}"
            )));
        }
        Ok(path.to_owned())
    })
}

#[cfg(not(target_os = "macos"))]
fn sdk_path(_: Option<OsString>, _: LinkControl<'_>) -> Result<PathBuf, LinkError> {
    Err(LinkError::Target(
        "linking for macOS on this host requires SDKROOT set to the absolute path of a macOS SDK"
            .into(),
    ))
}

pub(super) fn arguments(
    plan: &LinkPlan,
    runtime: &RuntimeLinkInputs,
    control: LinkControl<'_>,
) -> Result<Vec<OsString>, LinkError> {
    plan.validate()?;
    match plan.output_kind {
        OutputKind::Executable
        | OutputKind::PositionIndependentExecutable
        | OutputKind::SharedLibrary => {},
        OutputKind::Relocatable => {
            return Err(LinkError::Target(
                "ld64.lld does not support relocatable linking; emit a Mach-O object directly"
                    .into(),
            ));
        },
        OutputKind::StaticArchive => {
            return Err(LinkError::InvalidPlan(
                LinkPlanError::StaticArchiveArguments,
            ));
        },
        _ => return Err(LinkError::InvalidPlan(LinkPlanError::NonLinkOutput)),
    }
    if plan
        .startup
        .as_ref()
        .is_some_and(|startup| startup.dynamic_linker.is_some())
    {
        return Err(LinkError::Target(
            "macOS uses dyld; a custom ELF interpreter cannot be specified".into(),
        ));
    }
    // LIBRARY_PATH belongs to the compiler driver, not ld64 or dyld.
    // Never import the host toolchain's search path for a different CPU or OS.
    let paths = native_library_paths(plan.target.physical(), Target::HOST, || {
        std::env::var_os("LIBRARY_PATH")
    });
    render(plan, runtime, &Sdk::discover(control)?, &paths)
}

fn native_library_paths(
    target: Target,
    host: Target,
    read: impl FnOnce() -> Option<OsString>,
) -> Vec<PathBuf> {
    if target != host {
        return Vec::new();
    }
    // Empty entries must not implicitly trust the working directory.
    read()
        .iter()
        .flat_map(std::env::split_paths)
        .filter(|path| !path.as_os_str().is_empty())
        .collect()
}

fn render(
    plan: &LinkPlan,
    runtime: &RuntimeLinkInputs,
    sdk: &Sdk,
    native_paths: &[PathBuf],
) -> Result<Vec<OsString>, LinkError> {
    let arch = match plan.target.physical() {
        Target::MacosX64 => "x86_64",
        Target::MacosArm64 => "arm64",
        other => {
            return Err(LinkError::Target(format!(
                "expected a macOS target, got {}",
                other.name()
            )));
        },
    };
    let minimum = plan.target.macos_deployment_target().ok_or_else(|| {
        LinkError::Target(format!(
            "missing deployment target in {}",
            plan.target.codegen_triple()
        ))
    })?;
    let mut args = vec![OsString::from("-dead_strip")];
    if !plan.keep_debug_info {
        args.push("-S".into());
    }
    if plan.output_kind == OutputKind::SharedLibrary {
        let filename = plan.output_path.file_name().ok_or_else(|| {
            LinkError::Target(format!("missing dylib filename in {:?}", plan.output_path))
        })?;
        let mut install_name = OsString::from("@rpath/");
        install_name.push(filename);
        args.extend(["-install_name".into(), install_name]);
    } else {
        // dyld calls _main for hosted startup. LinkPlan entries are source
        // symbols, unlike explicit -e operands which are already linker names.
        args.push("-pie".into());
        if let Some(entry) = plan.startup.as_ref().and_then(|s| s.entry_symbol.as_ref()) {
            args.extend([OsString::from("-e"), format!("_{entry}").into()]);
        }
    }
    args.extend(plan.raw_args.iter().cloned());
    args.extend(
        [
            if plan.output_kind == OutputKind::SharedLibrary {
                "-dylib"
            } else {
                "-execute"
            },
            "-arch",
            arch,
            "-platform_version",
            "macos",
            minimum,
            &sdk.version,
            "-syslibroot",
        ]
        .map(OsString::from),
    );
    args.push(sdk.root.clone().into_os_string());
    args.extend(["-o".into(), operand(&plan.output_path)]);
    for symbol in &plan.exported_symbols {
        args.extend([
            OsString::from("-exported_symbol"),
            format!("_{symbol}").into(),
        ]);
    }
    let search_paths = [plan.search_paths.as_slice(), native_paths];
    for path in search_paths.into_iter().flatten() {
        args.extend(["-L".into(), operand(path)]);
    }
    for object in plan
        .startup
        .iter()
        .flat_map(|startup| &startup.objects)
        .chain(&plan.objects)
    {
        args.push(operand(object));
    }
    args.extend(
        plan.archive_inputs
            .iter()
            .map(|input| operand(input.path())),
    );
    args.extend(runtime.archives.iter().map(|path| operand(path)));
    let libraries = plan.libraries.iter().chain(&runtime.libraries);
    let raw = raw::RawOptions::parse(&plan.raw_args)?;
    // Logical libraries are searched by LLD. Only exact filenames need the
    // corresponding directories here, shared by every lookup in this link.
    let directories = if libraries.clone().any(|name| name.starts_with(':')) {
        exact_search_paths(&raw, search_paths, sdk)?
    } else {
        Vec::new()
    };
    for name in libraries {
        // These logical libraries are re-exported by libSystem. Do not look
        // for independent host libc, libm or pthread linker inputs.
        if matches!(
            name.as_str(),
            "System" | "c" | "m" | "libc" | "libm" | "dl" | "pthread"
        ) {
            continue;
        }
        if let Some(framework) = name.strip_suffix(".framework") {
            args.extend([OsString::from("-framework"), framework.into()]);
        } else if let Some(filename) = name.strip_prefix(':') {
            args.push(operand(&system_file(filename, &directories)?));
        } else {
            args.push(format!("-l{name}").into());
        }
    }
    if !raw.links_system {
        args.push("-lSystem".into());
    }
    Ok(args)
}

// A path starting with '@' would instead name a response file, even as the
// value of a flag. Keep the path relative without decoding its spelling.
fn operand(path: &Path) -> OsString {
    if matches!(
        path.as_os_str().as_encoded_bytes().first(),
        Some(b'@' | b'-')
    ) {
        Path::new(".").join(path).into_os_string()
    } else {
        path.as_os_str().to_owned()
    }
}

// Match ld64.lld's getRerootedSearchPaths: an existing SDK directory
// shadows the literal -L directory even when the file itself is missing.
// Don't canonicalize: a symlink spelling can have a different SDK mirror.
fn library_directory(path: &Path) -> Result<bool, LinkError> {
    use std::io::ErrorKind;
    match std::fs::metadata(path) {
        Ok(metadata) => Ok(metadata.is_dir()),
        Err(error) if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            Ok(false)
        },
        Err(error) => Err(LinkError::Driver {
            operation: "inspect library search directory",
            message: format!("{}: {error}", path.display()),
        }),
    }
}

fn exact_search_paths(
    raw: &raw::RawOptions,
    [project, native]: [&[PathBuf]; 2],
    sdk: &Sdk,
) -> Result<Vec<PathBuf>, LinkError> {
    // The driver appends the discovered SDK after user -syslibroot flags.
    // A final literal / resets all earlier roots.
    let roots = if sdk.root.as_os_str() == "/" {
        &[][..]
    } else {
        raw.syslibroots.as_slice()
    };
    let roots = roots.iter().chain(std::iter::once(&sdk.root));
    let mut directories = Vec::new();
    let mut add = |dir: &Path, explicit: bool| -> Result<(), LinkError> {
        let before = directories.len();
        if let Ok(relative) = dir.strip_prefix("/") {
            for root in roots.clone() {
                let candidate = root.join(relative);
                if library_directory(&candidate)? {
                    directories.push(candidate);
                }
            }
        }
        // Unlike explicit -L options, defaults have no host fallback.
        if explicit && directories.len() == before && library_directory(dir)? {
            directories.push(dir.to_owned());
        }
        Ok(())
    };
    for dir in [raw.library_paths.as_slice(), project, native]
        .into_iter()
        .flatten()
    {
        add(dir, true)?;
    }
    if !raw.no_standard_paths {
        add(Path::new("/usr/lib"), false)?;
        add(Path::new("/usr/local/lib"), false)?;
    }
    Ok(directories)
}

// Darwin has no GNU -l:filename. Do not silently substitute an archive for
// a dylib or vice versa. A .tbd is the SDK's link-time view of that dylib.
fn system_file(name: &str, directories: &[PathBuf]) -> Result<PathBuf, LinkError> {
    if Path::new(name).file_name() != Some(std::ffi::OsStr::new(name)) {
        return Err(LinkError::Target(format!(
            "invalid system library filename {name:?}"
        )));
    }
    for dir in directories {
        let path = dir.join(name);
        if name.ends_with(".dylib") {
            let stub = path.with_extension("tbd");
            if crate::path_is_file(&stub)? {
                return Ok(stub);
            }
        }
        if crate::path_is_file(&path)? {
            return Ok(path);
        }
    }
    Err(LinkError::Target(format!(
        "cannot find {name:?} in library search paths or macOS SDK; searched {directories:?}"
    )))
}

#[cfg(test)]
mod tests;
