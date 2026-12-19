//! Bind CLI setup actions to the installed default metaprogram. Its target
//! workspace and interception loop, not the argument parser, own the build.
use std::fmt::Write as _;
use std::io::{self, Read};
use std::path::Path;
use std::sync::Arc;

use jai_base::{DiagnosticCascadeGroup, DiagnosticLocation, DiagnosticSource, TextRange};
use jai_parse::quote_string_literal;
use jai_session::checks::{AutomaticCheck, CheckMode};
use jai_session::{SessionError, module_candidate_identity};

use super::{Args, Error};

/// Keep the position of the argument, not another copy of its text. The
/// command line is complete before setup and stays alive through reporting.
pub(super) struct Operand {
    argument: usize,
    action: Action,
    call: usize,
}

enum Action {
    Add(usize),
    Run(usize),
}

const RUN_PREFIX: &[u8] = b"#run {\n";

impl Operand {
    pub(super) fn add(argument: usize, number: usize) -> Self {
        Self {
            argument,
            action: Action::Add(number),
            call: 0,
        }
    }

    pub(super) fn run(argument: usize, number: usize) -> Self {
        Self {
            argument,
            action: Action::Run(number),
            call: 0,
        }
    }

    fn write_call(&mut self, source: &mut String, system: &[Vec<u8>]) {
        let bytes = system[self.argument].as_slice();
        let wrapped;
        let code = match self.action {
            Action::Add(_) => bytes,
            Action::Run(_) => {
                let suffix = if bytes.ends_with(b";") {
                    b"\n}\n".as_slice()
                } else {
                    b";\n}\n"
                };
                wrapped = [RUN_PREFIX, bytes, suffix].concat();
                &wrapped
            },
        };
        self.call = source.len();
        writeln!(
            source,
            "add_build_string({}, target);",
            quote_string_literal(code)
        )
        .unwrap();
    }

    fn project(&self, source: &mut DiagnosticSource, system: &[Vec<u8>]) -> Option<TextRange> {
        let (flag, number, start) = match self.action {
            Action::Add(n) => ("-add", n, 0),
            Action::Run(n) => ("-run", n, RUN_PREFIX.len()),
        };
        let bytes = system[self.argument].as_slice();
        let end = start + bytes.len();
        if source.bytes.get(start..end) != Some(bytes) {
            return None;
        }
        source.path = if number == 1 {
            format!("<command line: {flag}>")
        } else {
            format!("<command line: {flag} #{number}>")
        };
        if start != 0 || end != source.bytes.len() {
            source.bytes = bytes.into();
            source.lines = jai_base::LineIndex::new(bytes);
        }
        Some(TextRange::new(start, end))
    }
}

/// A generated delimiter has no user coordinates. Anchor at the corresponding
/// end of the operand instead.
fn relative_to(user: TextRange, range: TextRange) -> TextRange {
    let offset = |p: u32| (p.clamp(user.start, user.end) - user.start) as usize;
    TextRange::new(offset(range.start), offset(range.end))
}

/// Project bound records, including linker sites and ancestors of insertions.
/// Only direct children name the entry; only their immediate children need
/// adjusted origins. Never infer identity from a workspace-local file number.
pub(super) fn project_diagnostics(
    args: &Args,
    sources: &mut [DiagnosticSource],
    groups: &mut [DiagnosticCascadeGroup],
) {
    let Some(entry) = &args.setup_source else {
        return;
    };
    let is_entry = |s: &DiagnosticSource| Arc::ptr_eq(&s.bytes, entry);
    if !sources.iter().any(is_entry) {
        return;
    }
    let mut operands = jai_base::HashMap::default();
    for i in 0..sources.len() {
        let Some(origin) = &sources[i].origin else {
            continue;
        };
        if !is_entry(&sources[origin.parent.0 as usize]) {
            continue;
        }
        let call = origin.call_site.start as usize;
        let source = &mut sources[i];
        source.origin = None;
        source.source_origin = None;
        if let Ok(index) = args.setup_sources.binary_search_by_key(&call, |o| o.call)
            && let Some(span) =
                args.setup_sources[index].project(source, &args.config.arguments.system)
        {
            operands.insert(source.source, span);
        }
    }
    for source in &mut *sources {
        if let Some(origin) = &mut source.origin
            && let Some(&span) = operands.get(&origin.parent)
        {
            origin.call_site = relative_to(span, origin.call_site);
            origin.definition_site = origin.definition_site.map(|site| relative_to(span, site));
            if let Some(retained) = &mut source.source_origin {
                retained.call_site = origin.call_site;
                retained.definition_site = origin.definition_site;
            }
        }
    }
    let hidden = |id: jai_base::DiagnosticSourceRef| is_entry(&sources[id.0 as usize]);
    for group in groups {
        group
            .related
            .retain(|record| !record.source.is_some_and(hidden));
        for record in group.records_mut() {
            let Some(id) = record.source else { continue };
            if hidden(id) {
                record.source = None;
                record
                    .diagnostic
                    .set_location(DiagnosticLocation::Unlocated(TextRange::new(0, 0)));
            } else if let Some(&span) = operands.get(&id) {
                let range = relative_to(span, record.diagnostic.range());
                record.diagnostic.set_range(range).expect("bound record");
            }
        }
    }
}

// If a lookup fails, leave it to normal module admission to diagnose.
// Never assume a project-supplied Check has the stock plugin's layout.
fn custom_check(args: &Args) -> bool {
    let source = include_bytes!("../../../../../modules/Check/module.jai");
    !matches!(stock_module(args, "Check", Some(source)), Ok(true))
}

pub(super) fn automatic_check(args: &Args) -> Option<AutomaticCheck> {
    if !args.default_build()
        || !args.automatic_check
        || args.plugins().iter().any(|p| p == b"+Check")
    {
        return None;
    }
    if custom_check(args) {
        return Some(AutomaticCheck::Replacement);
    }
    // Plugin initialization may enable a check on the target.
    (!args.plugins().is_empty() || args.config.checks.observer_mode() != CheckMode::Off)
        .then_some(AutomaticCheck::Stock)
}

// Diagnose routing mistakes against the compiler's registry, before any
// generated plugin source is involved. Check owns parsing the values.
fn check_plugin_names(tokens: &[Vec<u8>]) -> Result<(), Error> {
    use jai_session::checks::CheckHost;
    let mut in_check = false;
    for token in tokens {
        if token.starts_with(b"+") {
            in_check = token == b"+Check";
            continue;
        }
        if !in_check {
            continue;
        }
        let arg = String::from_utf8_lossy(token);
        let Some((name, _)) = arg.split_once('=') else {
            return Err("+Check expects name=off|warning|error".into());
        };
        if CheckHost::Compiler
            .checks()
            .iter()
            .any(|c| c.name() == name)
        {
            return Err(format!(
                "`{name}` is a compiler check; use `-check {arg}` before `+Check`"
            )
            .into());
        }
        let names = CheckHost::Observer.checks();
        if !names.iter().any(|c| c.name() == name) {
            let choices = names
                .iter()
                .map(|c| c.name())
                .collect::<Vec<_>>()
                .join(", ");
            return Err(
                format!("unknown +Check option `{name}`; expected one of: {choices}").into(),
            );
        }
    }
    Ok(())
}

pub(super) const DEFAULT_METAPROGRAM: &str = "Default_Metaprogram.jai";

pub(super) fn default_metaprogram(
    args: &mut Args,
    cwd: &Path,
    checker: Option<AutomaticCheck>,
) -> Result<Arc<[u8]>, Error> {
    let template = args
        .config
        .module_dirs
        .last()
        .ok_or("missing distribution module directory")?
        .join(DEFAULT_METAPROGRAM);
    // BeginIntercept must originate in the entry file: that call identifies
    // the invocation target, independently of workspaces created by plugins.
    let mut source = args
        .config
        .protected_sources
        .as_ref()
        .expect("invocation inputs")
        .read_source(&template)
        .map_err(|failure| -> Error {
            let SessionError::Source { error, .. } = failure else {
                return failure.into();
            };
            let root = args.config.module_root_variable;
            let origin = root.map_or_else(
                || "the compiler's modules directory".to_owned(),
                |name| format!("the modules directory selected by `{name}`"),
            );
            let mut message = format!("cannot read `{DEFAULT_METAPROGRAM}` from {origin}: {error}");
            if error.kind() == io::ErrorKind::NotFound {
                if let Some(name) = root {
                    write!(
                        message,
                        "; set `{name}` to a complete modules directory or unset it"
                    )
                    .unwrap();
                } else {
                    message.push_str(
                        "; restore the modules directory from the matching compiler distribution",
                    );
                }
            }
            message.into()
        })?;
    source.push_str("\n#scope_file\n");
    if !args.plugins().is_empty() {
        source.push_str("Registry :: #import \"Metaprogram_Plugins\";\n");
    }
    // Give useful option routing hints before running stock plugins. Only
    // the admitted registry can bind a private hook to a plugin instance.
    if let Err(hint) = check_plugin_names(args.plugins())
        && stock_module(
            args,
            "Metaprogram_Plugins",
            Some(include_bytes!(
                "../../../../../modules/Metaprogram_Plugins/module.jai"
            )),
        )?
        && !custom_check(args)
    {
        return Err(hint);
    }
    if checker == Some(AutomaticCheck::Replacement) {
        source.push_str("Check :: #import \"Check\";\n");
    }

    // Give each -add/-run its own call site. Record final byte offsets as
    // we write them, including the original operand's generated wrapper.
    source.push_str("add_cli_sources :: (target: Workspace) {\n");
    for operand in &mut args.setup_sources {
        operand.write_call(&mut source, &args.config.arguments.system);
    }
    for path in args.sources() {
        writeln!(
            source,
            "add_build_file({}, target);",
            quote_string_literal(cwd.join(path).as_os_str().as_encoded_bytes())
        )
        .unwrap();
    }
    let output = cwd.join(args.entry_output());
    let name = output.file_name().ok_or("missing output filename")?;
    let directory = output.parent().expect("output has a filename");
    write!(
        source,
        "}}\n#run default_build(add_cli_sources, {}, {}, {}, .[",
        quote_string_literal(name.as_encoded_bytes()),
        quote_string_literal(directory.as_os_str().as_encoded_bytes()),
        args.output.is_some(),
    )
    .unwrap();
    for (i, token) in args.plugins().iter().enumerate() {
        if i != 0 {
            source.push_str(", ");
        }
        source.push_str(&quote_string_literal(token));
    }
    source.push_str("]);\n");
    u32::try_from(source.len())
        .map_err(|_| "default build exceeds the 32-bit byte-coordinate domain")?;
    Ok(source.into_bytes().into())
}

/// Resolve an explicit path directly; a bare name can be a file or module in a compiler search root.
pub(super) fn is_meta_path(name: &Path) -> bool {
    name.components().count() != 1
}

pub(super) fn resolve_meta<'a>(
    name: &Path,
    roots: impl Iterator<Item = &'a Path>,
) -> Result<std::path::PathBuf, Error> {
    if is_meta_path(name) {
        return Ok(name.to_owned());
    }
    for root in roots.chain([Path::new(".")]) {
        let [directory, file, exact] = jai_session::module_candidates(root, name);
        for candidate in [exact, file, directory] {
            if module_candidate_identity(&candidate)?.is_some() {
                return Ok(candidate);
            }
        }
    }
    Err(format!(
        concat!(
            "cannot locate metaprogram `{}`; bare names search `--- import_dir` roots, ",
            "source-local `modules/`, the compiler module root, and the invocation directory in order; ",
            "use `-meta ./path/to/Build.jai` to select an explicit file"
        ),
        name.display()
    )
    .into())
}

// Compare the selected file, not just its name: a project may replace any
// stock module. Explicit paths and symlinks to the stock file also count.
pub(super) fn same_file(path: &Path, stock: &Path) -> Result<bool, Error> {
    let Some(identity) = module_candidate_identity(path)? else {
        return Ok(false);
    };
    Ok(path == stock || module_candidate_identity(stock)? == Some(identity))
}

pub(super) fn stock_autorun(args: &Args) -> Result<bool, Error> {
    if !args.plugins().iter().any(|token| token == b"+Autorun") {
        return Ok(false);
    }
    stock_module(args, "Autorun", None)
}

// A remapped installation can itself supply a replacement. Only apply
// module-specific behavior to the exact implementation we know.
fn stock_module(args: &Args, name: &str, expected: Option<&[u8]>) -> Result<bool, Error> {
    let roots = &args.config.module_dirs;
    let stock = roots
        .last()
        .expect("stock modules")
        .join(name)
        .join("module.jai");
    // Same precedence as Workspace::resolve_module, including file overrides.
    for root in roots {
        for path in jai_session::module_candidates(root, name) {
            if let Some(identity) = module_candidate_identity(&path)? {
                if path != stock && module_candidate_identity(&stock)? != Some(identity) {
                    return Ok(false);
                }
                let Some(expected) = expected else {
                    return Ok(true);
                };
                let limit = expected.len() + 1;
                let mut bytes = Vec::with_capacity(limit);
                std::fs::File::open(&stock)?
                    .take(limit as u64)
                    .read_to_end(&mut bytes)?;
                return Ok(bytes == expected);
            }
        }
    }
    Ok(false)
}
