//! Hosted x64 and ARM64 PE images. The MSVC LLD driver owns SDK discovery: it uses the
//! semicolon-separated LIB supplied by a developer shell (or cross SDK), or
//! discovers Visual Studio, the UCRT and Windows SDK on the Windows host.
//! No compiler-side SDK cache or developer-shell subprocess is needed.

use std::ffi::OsString;
use std::path::{Path, PathBuf};

use jai_semantic_model::{TargetDelivery, TripleEnv};

use crate::{LinkError, LinkPlan, OutputKind};

// The dynamic MSVC CRT (/MD), matching the Rust runtime. Legacy stdio imports
// cover direct C ABI calls (e.g. printf) that modern SDK headers wrap inline.
const DEFAULT_LIBRARIES: &[&str] = &[
    "msvcrt.lib",
    "vcruntime.lib",
    "ucrt.lib",
    "legacy_stdio_definitions.lib",
    "kernel32.lib",
    "bcrypt.lib",
];

impl LinkPlan {
    /// Whether a hosted MSVC final link already supplies this logical dependency.
    /// Standalone archive consumers must provide the same SDK and CRT libraries;
    /// the archive itself contains objects, not a resolved Windows image.
    pub fn is_msvc_default_library(
        &self,
        request: &jai_semantic_model::ResolvedLibraryRequest,
    ) -> bool {
        use jai_semantic_model::{LinkerLibraryIdentity, ResolvedLibraryRequest};
        let ResolvedLibraryRequest::External(LinkerLibraryIdentity::LogicalName(name)) = request
        else {
            return false;
        };
        self.target.triple().environment() == TripleEnv::Msvc
            && match library(name) {
                Ok(None) => true,
                Ok(Some(file)) => DEFAULT_LIBRARIES
                    .iter()
                    .any(|lib| file.eq_ignore_ascii_case(std::ffi::OsStr::new(lib))),
                Err(_) => false,
            }
    }
}

/// Recognize LLD's missing default inputs, without replacing the OS error
/// retained in `LinkError::Failed` or blaming the SDK for a user's archive.
pub(super) fn sdk_diagnostic(stderr: &str) -> Option<String> {
    stderr.lines().find_map(|line| {
        let (_, input) = line.split_once("error: could not open '")?;
        let (name, reason) = input.split_once("': ")?;
        DEFAULT_LIBRARIES.iter().any(|lib| name.eq_ignore_ascii_case(lib)).then(|| format!(
            "cannot open `{name}`: {reason}; check the MSVC C++ tools and Windows SDK for the target architecture or set LIB to their matching MSVC, UCRT and UM directories separated by semicolons"
        ))
    })
}

pub(super) fn validate(plan: &LinkPlan) -> Result<(), LinkError> {
    if plan.target.delivery() != TargetDelivery::Hosted
        || !matches!(
            plan.output_kind,
            OutputKind::Executable
                | OutputKind::PositionIndependentExecutable
                | OutputKind::SharedLibrary
        )
    {
        return Err(LinkError::Target(
            "COFF objects are not PE images; use object output or a custom linker".into(),
        ));
    }
    for input in &plan.archive_inputs {
        let path = input.path();
        if path
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("dll"))
        {
            return Err(LinkError::Target(format!(
                "cannot link `{}` directly; specify its .lib import library",
                path.display()
            )));
        }
    }
    if plan.target.triple().environment() != TripleEnv::Msvc {
        return Err(LinkError::Target(format!(
            "cannot link `{}` as a Windows image; use {}",
            plan.target.codegen_triple(),
            plan.target.physical().default_triple()
        )));
    }
    if plan
        .startup
        .as_ref()
        .is_some_and(|startup| startup.dynamic_linker.is_some())
    {
        return Err(LinkError::Target(
            "a Windows image cannot specify an ELF interpreter".into(),
        ));
    }
    if plan.keep_debug_info != plan.debug_database.is_some() {
        return Err(LinkError::Target(
            "set the PDB output path exactly when Windows debug information is requested".into(),
        ));
    }
    if plan.import_library.is_some()
        && plan.output_kind != OutputKind::SharedLibrary
        && plan.exported_symbols.is_empty()
        && plan.exported_data.is_empty()
    {
        return Err(LinkError::Target(
            "an executable needs exports to produce an import library".into(),
        ));
    }
    if sidecars(plan).any(|p| p.file_name().is_none() || p == plan.output_path)
        || (plan.import_library.is_some() && plan.import_library == plan.debug_database)
    {
        return Err(LinkError::Target(
            "the PE image, import library and PDB need distinct file paths".into(),
        ));
    }
    Ok(())
}

fn sidecars(plan: &LinkPlan) -> impl Iterator<Item = &Path> {
    plan.import_library
        .iter()
        .chain(&plan.debug_database)
        .map(PathBuf::as_path)
}

pub(super) fn check_outputs(plan: &LinkPlan) -> Result<(), LinkError> {
    for path in sidecars(plan) {
        if !crate::path_is_file(path)? {
            return Err(LinkError::MissingOutput(path.to_owned()));
        }
    }
    Ok(())
}

fn option(prefix: &str, path: &Path) -> OsString {
    let mut value = OsString::from(prefix);
    value.push(path);
    value
}

fn library(input: &str) -> Result<Option<OsString>, LinkError> {
    // These are logical requests; exact filenames (the ':' spelling) never alias libc.
    if matches!(input, "libc" | "c" | "libm" | "m") {
        return Ok(None);
    }
    let name = input.strip_prefix(':').unwrap_or(input);
    if name.is_empty() || name.starts_with(['-', '@']) || name.contains(['/', '\\', ':']) {
        return Err(LinkError::Target(format!(
            "expected a Windows library name, got `{input}`; use an archive input for a path"
        )));
    }
    let extension = Path::new(name).extension();
    if extension.is_some_and(|ext| ext.eq_ignore_ascii_case("dll")) {
        return Err(LinkError::Target(format!(
            "cannot link `{name}` directly; specify its .lib import library"
        )));
    }
    Ok(Some(
        if input.starts_with(':') || extension.is_some_and(|ext| ext.eq_ignore_ascii_case("lib")) {
            name.into()
        } else {
            format!("{name}.lib").into()
        },
    ))
}

/// Render the plan. `main` and `wmain` select their respective CRT
/// startup via lld-link. Only an explicit raw entry bypasses that startup.
pub(super) fn arguments(plan: &LinkPlan, archives: &[PathBuf]) -> Result<Vec<OsString>, LinkError> {
    validate(plan)?;
    let machine = match plan.target.physical() {
        jai_semantic_model::Target::WindowsX64 => "/machine:x64",
        jai_semantic_model::Target::WindowsArm64 => "/machine:arm64",
        _ => return Err(LinkError::Target("expected a Windows target".into())),
    };
    // Distinct procedures can have identical code and observable addresses.
    let mut args = vec![OsString::from(machine), OsString::from("/opt:noicf")];
    if plan.output_kind == OutputKind::SharedLibrary {
        args.push("/dll".into());
    } else {
        args.push("/subsystem:console".into());
    }
    args.extend(plan.raw_args.iter().cloned());
    if let Some(entry) = plan
        .startup
        .as_ref()
        .and_then(|startup| startup.entry_symbol.as_ref())
    {
        args.push(format!("/entry:{entry}").into());
    }
    args.push(option("/out:", &plan.output_path));
    // Never let LLD derive sibling paths: the caller stages and publishes
    // every output, including the import library of an exporting executable.
    args.push(match &plan.import_library {
        Some(path) => option("/implib:", path),
        None => "/noimplib".into(),
    });
    if let Some(path) = &plan.debug_database {
        args.push("/debug:full".into());
        args.push(option("/pdb:", path));
        args.push("/pdbaltpath:%_PDB%".into());
    } else {
        args.push("/debug:none".into());
    }
    for (symbols, suffix) in [(&plan.exported_symbols, ""), (&plan.exported_data, ",DATA")] {
        for name in symbols {
            if name.is_empty() || name.contains([',', '=']) {
                return Err(LinkError::Target(format!(
                    "cannot represent `{name}` as a literal /export name"
                )));
            }
            args.push(format!("/export:{name}{suffix}").into());
        }
    }
    args.extend(
        plan.search_paths
            .iter()
            .map(|path| option("/libpath:", path)),
    );
    for path in plan
        .startup
        .iter()
        .flat_map(|startup| &startup.objects)
        .chain(&plan.objects)
        .map(PathBuf::as_path)
        .chain(plan.archive_inputs.iter().map(crate::ArchiveInput::path))
        .chain(archives.iter().map(PathBuf::as_path))
    {
        // Avoid interpreting a relative filename as a flag or response file.
        args.push(
            if matches!(
                path.as_os_str().as_encoded_bytes().first(),
                Some(b'-' | b'@')
            ) {
                Path::new(".").join(path).into_os_string()
            } else {
                path.as_os_str().to_owned()
            },
        );
    }
    add_libraries(&mut args, &plan.libraries)?;
    for name in DEFAULT_LIBRARIES {
        args.push(format!("/defaultlib:{name}").into());
    }
    Ok(args)
}

pub(super) fn add_libraries(
    args: &mut Vec<OsString>,
    libraries: &[String],
) -> Result<(), LinkError> {
    for input in libraries {
        if let Some(name) = library(input)? {
            args.push(name);
        }
    }
    Ok(())
}

/// The official LLVM Windows installer makes updating PATH optional. Only
/// try its conventional location after a miss, never on a failed inspection,
/// with an explicit override or instead of a distribution's own tool.
#[cfg(windows)]
pub(super) fn installed_llvm_fallback(
    tool: crate::tool_resolution::ToolResolution,
) -> crate::tool_resolution::ToolResolution {
    use crate::tool_resolution::ToolResolution;
    let ToolResolution::Missing {
        tool,
        mut searched,
        source,
    } = tool
    else {
        return tool;
    };
    if let Some(root) = std::env::var_os("ProgramFiles").map(PathBuf::from)
        && root.is_absolute()
    {
        let candidate = root.join("LLVM").join("bin").join("lld-link.exe");
        match ToolResolution::fixed(&tool, candidate, source.clone()) {
            ToolResolution::Missing {
                searched: paths, ..
            } => searched.extend(paths),
            result => return result,
        }
    }
    ToolResolution::Missing {
        tool,
        searched,
        source,
    }
}

#[cfg(test)]
mod tests;
