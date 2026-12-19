//! Offline source browser. Visit one outline at a time; no workspace,
//! semantic demands, compiler effects or persistent index.

mod hints;
use std::borrow::Cow;
use std::fmt::Write;
use std::path::{Path, PathBuf};
use std::{fs, io};

pub(crate) use hints::add_hints;
use jai_base::{FileId, LineIndex, TextRange, escape_terminal_controls_preserving_lines};
use jai_ir::{
    BranchId, ConditionalBranch, ConditionalBranchRef, DeclKind, IrFile, MandatoryKind,
    ModuleDirectiveKind, RootBinding, ScopeVisibility,
};
use jai_semantic_model::TargetSpec;
use rustc_hash::FxHashSet;

use crate::SessionError;
use crate::workspace::{
    ModuleEntry, PhysicalSource, classify_module_entry, is_regular_source, resolve_module_path,
    similar_module,
};

#[derive(Debug)]
pub enum Query {
    Modules,
    Module {
        name: String,
        symbol: Option<String>,
    },
    Search {
        module: Option<String>,
        text: String,
    },
}

/// Resolve source modules in import order and render plain text for stdout.
/// Search matches exported names by ASCII case-insensitive substring. Exact names come
/// first, then name prefixes, then word prefixes (shorter names first), then other matches.
/// A scoped search uses the exact module name and visits only that module's exports.
pub fn browse(roots: &[PathBuf], query: Query) -> Result<String, SessionError> {
    crate::build::on_compiler_stack(|| {
        let mut output = String::new();
        match &query {
            Query::Modules => {
                for name in modules(roots, true)? {
                    if let Some(entry) = resolve(roots, &name)? {
                        writeln!(output, "{name}  {}", entry.path().display()).unwrap();
                    }
                }
            },
            Query::Module { name, symbol } => {
                let entry =
                    resolve(roots, name)?.ok_or_else(|| missing_module(roots, name, false))?;
                writeln!(output, "#import \"{name}\";  // {}", entry.path().display()).unwrap();
                let mut found = false;
                visit(&entry, None, |file| {
                    if symbol.is_none() {
                        if file.path == entry.path() {
                            // When the header directly precedes an export or
                            // parameter list, that item prints it instead.
                            let source = String::from_utf8_lossy(file.ir.source());
                            let lines = source.split_inclusive('\n');
                            let mut end = 0;
                            for line in lines {
                                if !line.trim_start().starts_with("//") {
                                    break;
                                }
                                end += line.len();
                            }
                            let attached = |span: TextRange| {
                                source
                                    .get(end..span.start as usize)
                                    .is_some_and(|gap| gap.trim().is_empty() && !gap.contains('\n'))
                            };
                            if end != 0
                                && !file
                                    .ir
                                    .module_parameters()
                                    .any(|params| attached(params.range))
                                && !file.exports().any(|row| attached(row.span))
                            {
                                output.push_str(&source[..end]);
                            }
                        }
                        for params in file.ir.module_parameters().filter(|_| !file.via_import) {
                            file.print(
                                &mut output,
                                file.ir
                                    .declaration_header(params.owner)
                                    .unwrap_or(params.range),
                                params.branch,
                                &[],
                            );
                        }
                    }
                    let mut previous = None;
                    for row in file.exports() {
                        if symbol.as_deref().is_some_and(|s| s != row.name.as_str()) {
                            continue;
                        }
                        if previous == Some(row.syntax) {
                            continue;
                        }
                        previous = Some(row.syntax);
                        found = true;
                        let span = if symbol.is_some()
                            && matches!(
                                row.kind,
                                DeclKind::Struct | DeclKind::Union | DeclKind::Enum
                            ) {
                            row.span
                        } else {
                            file.ir.declaration_header(row.syntax).unwrap_or(row.span)
                        };
                        file.print(&mut output, span, row.branch, row.notes());
                    }
                })?;
                if let Some(symbol) = symbol
                    && !found
                {
                    // Offer a copyable command only for plain shell words.
                    let plain = |word: &str| {
                        word.bytes()
                            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-' | b'/'))
                    };
                    let hint = if plain(name) && plain(symbol) {
                        format!("jai doc {name} --search {symbol}")
                    } else {
                        "jai doc MODULE --search TEXT".into()
                    };
                    return Err(SessionError::Entry(format!(
                        "no exported declaration `{name}.{symbol}`; search with `{hint}`"
                    )));
                }
            },
            Query::Search { module, text } => {
                let needle = text.to_ascii_lowercase();
                let mut prefixes = String::new();
                let mut word_prefixes = Vec::new();
                let mut partials = String::new();
                let mut candidate = String::new();
                let mut search = |name: &str, entry: &Source| {
                    visit(entry, None, |file| {
                        for row in file.exports() {
                            let symbol = row.name.as_str();
                            candidate.clear();
                            candidate.push_str(symbol);
                            candidate.make_ascii_lowercase();
                            let mut word_prefix = None;
                            let matches = if candidate == needle {
                                &mut output
                            } else if !needle.is_empty() && candidate.starts_with(&needle) {
                                &mut prefixes
                            } else if !candidate.contains(&needle) {
                                continue;
                            } else if !needle.is_empty()
                                && matches_identifier_word_start(symbol, &candidate, &needle)
                            {
                                word_prefix.insert(String::new())
                            } else {
                                &mut partials
                            };
                            writeln!(
                                matches,
                                "{name}.{symbol}{}  {}:{}",
                                file.guards(row.branch),
                                file.path.display(),
                                file.line(row.span)
                            )
                            .unwrap();
                            if let Some(row) = word_prefix {
                                word_prefixes.push((symbol.len(), row));
                            }
                        }
                    })
                };
                if let Some(name) = module {
                    let entry =
                        resolve(roots, name)?.ok_or_else(|| missing_module(roots, name, true))?;
                    search(name, &entry)?;
                } else {
                    for name in modules(roots, true)? {
                        if let Some(entry) = resolve(roots, &name)? {
                            search(&name, &entry)?;
                        }
                    }
                }
                output.push_str(&prefixes);
                word_prefixes.sort_by_key(|(length, _)| *length);
                for (_, row) in word_prefixes {
                    output.push_str(&row);
                }
                output.push_str(&partials);
                if output.is_empty() {
                    return Err(SessionError::Entry(match module {
                        Some(name) => {
                            format!("no exported name in module `{name}` contains `{text}`")
                        },
                        None => format!("no exported name contains `{text}`"),
                    }));
                }
            },
        }
        Ok(escape_terminal_controls_preserving_lines(&output))
    })
}

// Recognize word boundaries in the original spelling, not the folded name:
// line_split, GameController, XMLController. Use bytes because the fold is ASCII.
fn matches_identifier_word_start(symbol: &str, folded: &str, needle: &str) -> bool {
    let symbol = symbol.as_bytes();
    (1..symbol.len()).any(|at| {
        let before = symbol[at - 1];
        let current = symbol[at];
        let boundary = before == b'_'
            || (current.is_ascii_uppercase()
                && (before.is_ascii_lowercase()
                    || before.is_ascii_digit()
                    || (before.is_ascii_uppercase()
                        && symbol.get(at + 1).is_some_and(u8::is_ascii_lowercase))));
        boundary && folded.as_bytes()[at..].starts_with(needle.as_bytes())
    })
}

fn missing_module(roots: &[PathBuf], name: &str, allow_dots: bool) -> SessionError {
    // Without --search a dot separates a module from its declaration. In
    // both modes a leading `-` or `+` starts an option or plugin operand.
    let help = similar_module(roots, name, |module| {
        (allow_dots || !module.contains('.')) && !module.starts_with(['-', '+'])
    })
    .map_or_else(
        || "list modules with `jai doc`".into(),
        |module| format!("did you mean module `{module}`?"),
    );
    SessionError::Entry(format!("module `{name}` not found; {help}"))
}

fn modules(roots: &[PathBuf], include_submodules: bool) -> Result<Vec<String>, SessionError> {
    let mut names = vec!["Compiler".to_owned()];
    for root in roots {
        let mut pending = vec![(root.clone(), String::new())];
        while let Some((directory, prefix)) = pending.pop() {
            let entries = match fs::read_dir(&directory) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
                result => result.map_err(|e| SessionError::source(&directory, e))?,
            };
            for entry in entries {
                let entry = entry.map_err(|e| SessionError::source(&directory, e))?;
                let leaf = entry.file_name();
                let Some(leaf) = leaf.to_str() else {
                    continue;
                };
                let path = entry.path();
                let kind = entry
                    .file_type()
                    .map_err(|e| SessionError::source(&path, e))?;
                match classify_module_entry(&path, kind, leaf, is_regular_source)? {
                    Some(ModuleEntry::Directory) => {
                        let name = if prefix.is_empty() {
                            leaf.to_owned()
                        } else {
                            format!("{prefix}/{leaf}")
                        };
                        // Symlinked modules can be listed but do not open a
                        // second traversal or a directory cycle.
                        if include_submodules && kind.is_dir() {
                            pending.push((path, name.clone()));
                        }
                        names.push(name);
                    },
                    Some(ModuleEntry::JaiSuffix(stem)) if prefix.is_empty() && !stem.is_empty() => {
                        names.push(stem.to_owned());
                    },
                    _ => {},
                }
            }
        }
    }
    names.sort_unstable();
    names.dedup();
    Ok(names)
}

#[derive(Clone)]
enum Source {
    Compiler,
    Disk(PathBuf),
}

impl Source {
    fn path(&self) -> &Path {
        match self {
            Self::Compiler => Path::new("<compiler>/Compiler.jai"),
            Self::Disk(path) => path,
        }
    }
}

fn resolve(roots: &[PathBuf], name: &str) -> Result<Option<Source>, SessionError> {
    if name == "Compiler" {
        return Ok(Some(Source::Compiler));
    }
    Ok(resolve_module_path(roots, name)?.map(Source::Disk))
}

#[derive(Clone, Default, PartialEq, Eq, Hash)]
struct Guards(Vec<Guard>);

#[derive(Clone, PartialEq, Eq, Hash)]
struct Guard {
    condition: String,
    value: Option<bool>,
    arm: Arm,
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum Arm {
    Then,
    Else,
    Case(String),
}

impl std::fmt::Display for Guards {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for guard in &self.0 {
            write!(out, " [#if {}", guard.condition)?;
            match &guard.arm {
                Arm::Then => (),
                Arm::Else => out.write_str(" else")?,
                Arm::Case(label) => write!(out, " {label}")?,
            }
            out.write_str("]")?;
        }
        Ok(())
    }
}

struct File<'a> {
    path: &'a Path,
    ir: &'a IrFile,
    inherited: &'a Guards,
    via_import: bool,
    target: Option<TargetSpec>,
    lines: std::cell::OnceCell<LineIndex>,
}

impl File<'_> {
    fn exports(&self) -> impl Iterator<Item = &jai_ir::DeclOutline> {
        self.ir
            .outline()
            .declarations()
            .map(|(_, row)| row)
            .filter(|row| {
                row.visibility == ScopeVisibility::Export && row.published_name().is_some()
            })
    }
    fn text(&self, span: TextRange) -> Cow<'_, str> {
        String::from_utf8_lossy(&self.ir.source()[span.start as usize..span.end as usize])
    }
    fn line(&self, span: TextRange) -> u32 {
        self.lines
            .get_or_init(|| LineIndex::new(self.ir.source()))
            .position(span.start)
            .line
            + 1
    }
    fn guards(&self, mut branch: Option<BranchId>) -> Guards {
        let mut guards = Vec::new();
        while let Some(id) = branch {
            let arm = self.ir.outline().branch(id).expect("outline branch");
            guards.push(ConditionalBranchRef {
                owner: arm.conditional,
                branch: arm.when,
            });
            branch = arm.parent;
        }
        self.describe(guards.into_iter().rev())
    }
    fn describe(&self, guards: impl IntoIterator<Item = ConditionalBranchRef>) -> Guards {
        let mut result = self.inherited.to_owned();
        for guard in guards {
            if let Some((parsed, condition, case)) = self.ir.guard_syntax(guard) {
                let arm = match guard.branch {
                    ConditionalBranch::Then => Arm::Then,
                    ConditionalBranch::Else => Arm::Else,
                    ConditionalBranch::Case(_) => {
                        Arm::Case(self.text(case.expect("case label")).trim().to_owned())
                    },
                };
                result.0.push(Guard {
                    condition: self.text(parsed.tree.span(condition)).into_owned(),
                    value: self
                        .target
                        .and_then(|target| hints::target_condition(parsed, condition, target)),
                    arm,
                });
            }
        }
        result
    }
    fn print(
        &self,
        output: &mut String,
        span: TextRange,
        branch: Option<BranchId>,
        notes: &[TextRange],
    ) {
        writeln!(
            output,
            "\n// {}:{}{}",
            self.path.display(),
            self.line(span),
            self.guards(branch)
        )
        .unwrap();
        let trivia = self.ir.leading_trivia(span.start);
        let before = self.text(trivia);
        // A comment trailing the previous token belongs to that token.
        let before = if trivia.start == 0 {
            &*before
        } else {
            before.split_once('\n').map_or("", |(_, rest)| rest)
        };
        if let Some((comments, indent)) = before.rsplit_once('\n')
            && indent.trim().is_empty()
        {
            if comments.trim_start().starts_with("/*")
                && comments.trim_end_matches([' ', '\t', '\r']).ends_with("*/")
            {
                writeln!(output, "{}", comments.trim()).unwrap();
            } else {
                let lines = comments
                    .rsplit('\n')
                    .map(str::trim)
                    .take_while(|line| line.starts_with("//"))
                    .collect::<Vec<_>>();
                for line in lines.into_iter().rev() {
                    writeln!(output, "{line}").unwrap();
                }
            }
        }
        write!(output, "{}", self.text(span).trim()).unwrap();
        for &note in notes.iter().filter(|note| note.start >= span.end) {
            write!(output, " {}", self.text(note)).unwrap();
        }
        output.push('\n');
    }
}

/// Walk literal #loads and, for doc pages, exported path imports. The
/// physical identity breaks cycles including symlinks and `../` aliases.
fn visit(
    entry: &Source,
    hints: Option<(TargetSpec, &[&str])>,
    mut emit: impl FnMut(&File<'_>),
) -> Result<(), SessionError> {
    enum Work {
        Enter {
            source: Source,
            inherited: Guards,
            via_import: bool,
        },
        Leave((u64, u64)),
    }
    let mut pending = vec![Work::Enter {
        source: entry.clone(),
        inherited: Guards::default(),
        via_import: false,
    }];
    let mut ancestors = FxHashSet::default();
    let mut seen = FxHashSet::default();
    while let Some(work) = pending.pop() {
        let (source, inherited, via_import) = match work {
            Work::Leave(key) => {
                ancestors.remove(&key);
                continue;
            },
            Work::Enter {
                source,
                inherited,
                via_import,
            } => (source, inherited, via_import),
        };
        let path = source.path();
        let bytes = match &source {
            Source::Compiler => jai_compiler_schema::compiler_module_source()
                .as_bytes()
                .into(),
            Source::Disk(path) => {
                if !is_regular_source(path)? {
                    if via_import || !inherited.0.is_empty() {
                        continue;
                    }
                    return Err(SessionError::Entry(format!(
                        "{}: not a regular Jai source",
                        path.display()
                    )));
                }
                let input = PhysicalSource::open(path)?.ok_or_else(|| {
                    SessionError::Entry(format!("{}: source disappeared", path.display()))
                })?;
                let key = input.identity();
                if ancestors.contains(&key) || !seen.insert((key, inherited.clone(), via_import)) {
                    continue;
                }
                let bytes = input.read(path)?;
                // An unmatched leaf can still export a name split by an
                // identifier escape. Let the outline decide in that case, and
                // always keep files that could #load a provider.
                if let Some((_, wanted)) = hints
                    && let Ok(text) = std::str::from_utf8(&bytes)
                    && !text.contains("#load")
                    && !text.contains("#module_parameters")
                    && !wanted.iter().any(|name| text.contains(name))
                    && !text.contains('\\')
                {
                    continue;
                }
                ancestors.insert(key);
                pending.push(Work::Leave(key));
                bytes.into()
            },
        };
        let ir = IrFile::parse(FileId(0), bytes);
        let file = File {
            path,
            ir: &ir,
            inherited: &inherited,
            via_import,
            target: hints.map(|(target, _)| target),
            lines: Default::default(),
        };
        emit(&file);
        let mark = pending.len();
        // Only bare imports into the export scope contribute unqualified
        // names. Match by token once, not by scanning the roots per directive.
        // Diagnostic hints keep their existing load-only fast path.
        let public_imports: FxHashSet<_> = if hints.is_none() {
            ir.outline()
                .roots()
                .iter()
                .filter(|root| {
                    root.kind == MandatoryKind::Import
                        && root.binding == RootBinding::Standalone
                        && root.visibility == ScopeVisibility::Export
                })
                .map(|root| root.token)
                .collect()
        } else {
            FxHashSet::default()
        };
        for site in ir.module_directives() {
            let Some(operand) = site.path() else {
                continue;
            };
            let imported = site.kind == ModuleDirectiveKind::Import;
            if imported
                && (!public_imports.contains(&site.directive_token)
                    || site
                        .argument_groups
                        .iter()
                        .any(|group| !group.arguments.is_empty()))
            {
                continue;
            }
            let kind = operand.kind;
            if !matches!(
                kind,
                jai_ir::ModulePathKind::File | jai_ir::ModulePathKind::Directory
            ) {
                // Named imports are documented at the named module.
                continue;
            }
            let mut child = path.with_file_name(&operand.value);
            if kind == jai_ir::ModulePathKind::Directory {
                child.push("module.jai");
            }
            pending.push(Work::Enter {
                source: Source::Disk(child),
                inherited: file.describe(site.conditional_branches.iter().copied()),
                via_import: via_import || imported,
            });
        }
        pending[mark..].reverse();
    }
    Ok(())
}
