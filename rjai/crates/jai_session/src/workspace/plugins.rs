//! Bind the installed plugin registry to the invocation. The physical module
//! stays intact; only its registry load needs a generated source, and only
//! when this workspace actually imports plugins.

use std::fmt::Write as _;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use jai_base::{FileId, SourceOrigin, SourceOriginParent, TextRange};
use jai_check::ScopeFileId;
use jai_core::Diag;

use super::Workspace;
use super::admission::{check_source_size, module_candidate_identity};
use crate::{InvocationArguments, SessionError};

pub(super) struct Plugins {
    arguments: Arc<InvocationArguments>,
    pub module: Option<FileId>,
    pub host: Host,
    generated: Option<Registry>,
}

/// Only the default build owns the explicit plugin subscription. Both
/// compiler-supplied callers are private, unlike an authored metaprogram.
pub(super) enum Host {
    User,
    DefaultBuild(FileId),
    Observer(FileId),
}

struct Registry {
    file: FileId,
    factories: Box<[Factory]>,
}

/// The ranges are in the emitted source, not reconstructed from errors.
struct Factory {
    token: usize,
    import: Range<usize>,
    call: Range<usize>,
}

impl Plugins {
    pub fn new(arguments: &Arc<InvocationArguments>) -> Self {
        Self {
            arguments: Arc::clone(arguments),
            module: None,
            host: Host::User,
            generated: None,
        }
    }

    fn name(&self, factory: &Factory) -> &[u8] {
        &self.arguments.plugin_tokens()[factory.token][1..]
    }

    pub fn names(&self) -> impl Iterator<Item = &[u8]> {
        self.generated
            .iter()
            .flat_map(|registry| &registry.factories)
            .map(|site| self.name(site))
    }

    pub fn is_private_source(&self, file: FileId) -> bool {
        matches!(self.host, Host::DefaultBuild(id) | Host::Observer(id) if id == file)
            || self
                .generated
                .as_ref()
                .is_some_and(|registry| registry.file == file)
    }

    fn render(&self) -> Option<(String, Vec<Factory>)> {
        let mut names = self
            .arguments
            .plugin_tokens()
            .iter()
            .enumerate()
            .filter_map(|(index, arg)| {
                let name = arg.strip_prefix(b"+")?;
                (!name.is_empty()).then_some((index, name))
            })
            .peekable();
        names.peek()?;
        let mut source = String::from("#scope_file\n");
        let mut arms = String::new();
        let mut factories = Vec::new();
        for (index, (token, name)) in names.enumerate() {
            let literal = jai_parse::quote_string_literal(name);
            let start = source.len();
            writeln!(source, "factory_{index} :: #import {literal};").unwrap();
            let arm = arms.len();
            writeln!(
                arms,
                "if name == {literal} return true, factory_{index}.get_plugin();"
            )
            .unwrap();
            factories.push(Factory {
                token,
                import: start..source.len(),
                call: arm..arms.len(),
            });
        }
        source.push_str(
            "#scope_export\nget_plugin :: (name:string) -> bool, *Metaprogram_Plugin {\n",
        );
        let base = source.len();
        for site in &mut factories {
            site.call = base + site.call.start..base + site.call.end;
        }
        writeln!(source, "{arms}return false, null;\n}}").unwrap();

        // The plugin slot is its factory ordinal, not its argument index.
        // Never specialize an ambiguous group or a guest's own registry.
        let mut checks = factories
            .iter()
            .enumerate()
            .filter(|(_, f)| self.name(f) == b"Check");
        if matches!(self.host, Host::DefaultBuild(_))
            && let Some((index, _)) = checks.next()
            && checks.next().is_none()
        {
            writeln!(source, "#scope_file\n\
                Check_Flags :: #type (p: *Metaprogram_Plugin) -> Intercept_Flags;\n\
                #scope_export\n\
                #if #exists(factory_{index}.plugin_intercept_flags) {{\n\
                    default_check_subscription :: (plugins: []*Metaprogram_Plugin) -> *Metaprogram_Plugin, Check_Flags {{\n\
                        return plugins[{index}], factory_{index}.plugin_intercept_flags;\n\
                    }}\n\
                }}").unwrap();
        }
        Some((source, factories))
    }
}

impl Workspace {
    /// A hard link can be the first spelling admitted. Matching contents alone
    /// do not entitle a project copy to replace its own sibling registry.
    pub(super) fn installed_plugin_module(
        &self,
        path: &Path,
        identity: (u64, u64),
        bytes: &[u8],
    ) -> Result<Option<PathBuf>, SessionError> {
        if self.plugins.module.is_some()
            || bytes != include_bytes!("../../../../modules/Metaprogram_Plugins/module.jai")
        {
            return Ok(None);
        }
        let Some(root) = self.module_dirs.last() else {
            return Ok(None);
        };
        let stock = root.join("Metaprogram_Plugins/module.jai");
        if path != stock
            && (self.paths.contains_key(&stock)
                || module_candidate_identity(&stock)? != Some(identity))
        {
            return Ok(None);
        }
        Ok(Some(stock))
    }

    pub(super) fn load_plugin_registry(
        &mut self,
        unit: ScopeFileId,
        span: TextRange,
        requested: &mut Option<PathBuf>,
    ) -> Result<Option<FileId>, SessionError> {
        if let Some(registry) = &self.plugins.generated {
            return Ok(Some(registry.file));
        }
        let directory = self
            .module_dirs
            .last()
            .expect("installed plugin module")
            .join("Metaprogram_Plugins");
        let Some((source, factories)) = self.plugins.render() else {
            // Even when the entry was an alias, load the installed empty registry.
            let path = directory.join("registry.jai");
            let file = self.acquire(&path)?;
            if file.is_none() {
                *requested = Some(path);
            }
            return Ok(file);
        };
        let path = Path::new("<plugins>/registry.jai");
        check_source_size(path, source.len())?;
        let origin = SourceOrigin {
            parent: SourceOriginParent::External(Arc::clone(self.source_capture(unit))),
            call_site: span,
            definition_site: None,
            label: "plugin registry".into(),
        };
        let file = self.admit_generated_source(
            path,
            source.into_bytes().into(),
            Some(origin),
            Some(directory),
        );
        self.plugins.generated = Some(Registry {
            file,
            factories: factories.into_boxed_slice(),
        });
        Ok(Some(file))
    }

    pub(crate) fn explain_plugin_error(&self, diag: &mut Diag) {
        let private = |(file, _)| self.plugins.is_private_source(file);
        diag.notes
            .retain(|note| !note.location.is_some_and(private));
        let Some((file, span)) = diag.location else {
            return;
        };
        if self.plugins.module == Some(file) && diag.code == "COMPILER_REPORT" {
            // Reports from stock initialization already name the plugin.
            diag.location = None;
            return;
        }
        if !self.plugins.is_private_source(file) {
            return;
        }
        diag.location = None;
        // Keep the actual type error at a hook binding or call. Use the
        // retained tokens, not the reporter's wording or a generated alias.
        let root = self.sources[file.0 as usize]
            .outline_ir()
            .fragments()
            .root();
        if root
            .identifiers(span)
            .any(|name| name.as_str() == "plugin_intercept_flags")
        {
            diag.message
                .insert_str(0, "`Check.plugin_intercept_flags`: ");
            return;
        }
        let Some(registry) = self.plugins.generated.as_ref().filter(|r| r.file == file) else {
            return;
        };
        let offset = span.start as usize;
        for site in &registry.factories {
            let name = || String::from_utf8_lossy(self.plugins.name(site));
            if site.import.contains(&offset) && diag.code == "MISSING_SOURCE" {
                let name = name();
                diag.message = format!("cannot find build plugin `{name}`");
                diag.notes = vec![jai_core::DiagNote::help(format!(
                    "use `--modules-dir <dir>` before `+{name}` to add a module search directory"
                ))];
            } else if site.call.contains(&offset) {
                diag.message = format!(
                    "build plugin `{}` needs one matching `get_plugin` procedure",
                    name()
                );
                diag.notes = vec![jai_core::DiagNote::help(
                    "export `get_plugin :: () -> *Metaprogram_Plugin`",
                )];
            } else {
                continue;
            }
            return;
        }
    }
}
