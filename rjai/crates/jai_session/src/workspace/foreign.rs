//! Foreign bindings retain the exact source handle selected in the defining
//! scope. Only requests observed in the sealed native graph reach the driver.

use std::sync::Arc;

use jai_check::{LibraryError, LookupRequest, LookupSite, unique_library_name};
use jai_lower_jir::ForeignAuthority;
use jai_semantic_model::{
    DeclarationIdentityIssuer, FileNamespaceId, LibraryKind, LibrarySpec, LinkerLibraryIdentity,
    LogicalDeclarationId, ResolvedLibraryRequest,
};

use super::*;
use crate::LibraryRequirement;

#[derive(Default)]
pub(super) struct ForeignBindings {
    libraries: Map<DefId, Library>,
    // Canonical source provenance for link requests shared by multiple declarations.
    provenance: Map<ResolvedLibraryRequest, DefId>,
    issuers: Map<ScopeFileId, DeclarationIdentityIssuer>,
    definitions: Map<DefId, LogicalDeclarationId>,
}

pub(super) struct Library {
    pub spec: LibrarySpec,
    pub identity: ResolvedLibraryRequest,
    declaration: jai_base::DiagnosticSourceSpan,
}

impl Workspace {
    pub(super) fn external_data_library(
        &self,
        def: DefId,
        handle: LibraryHandle,
    ) -> Arc<jai_jir::ExternalDataLibrary> {
        let selected = self.selected_library(handle);
        // Even SDK libraries can contain directly linked data. Only an
        // explicit shared request establishes DLL storage for this symbol.
        let dll_import = self.target_spec().target().os() == jai_semantic_model::TargetOs::Windows
            && matches!(&selected.identity, ResolvedLibraryRequest::External(_))
            && (selected
                .spec
                .modifiers
                .contains(&jai_semantic_model::LibraryModifier::NoStaticLibrary)
                || Path::new(&selected.spec.name)
                    .extension()
                    .is_some_and(|ext| ext.eq_ignore_ascii_case("dll")));
        let data = self.defs[def];
        Arc::new(jai_jir::ExternalDataLibrary {
            provider: self.provider(data.file, data.span, def.to_u32()),
            identity: selected.identity.clone(),
            dll_import,
            host: selected.identity.host_request(Some(&selected.spec)),
            declaration: selected.declaration.clone(),
        })
    }

    /// The implicit Linux runtime's `getrandom` linkage uses the `libc`
    /// handle from its authored `POSIX :: #import "POSIX"` dependency. Do
    /// not re-export the handle or resolve a library from its spelling alone.
    pub(super) fn runtime_posix_library(
        &self,
        def: DefId,
        request: LookupRequest,
        bypasses: &mut Vec<PendingBypass>,
    ) -> Result<Option<DefId>, LibraryError> {
        if self.target.os() != jai_semantic_model::TargetOs::Linux
            || self.runtime != Some(self.files[self.defs[def].file].module)
        {
            return Ok(None);
        }
        let Some(import) = unique_library_name(
            self,
            LookupRequest {
                symbol: SymId::intern("POSIX"),
                ..request
            },
            &[],
            bypasses,
        )?
        else {
            return Ok(None);
        };
        let Some(&id) = self.bound_imports.get(&import) else {
            return Ok(None);
        };
        let mutation = self.mutations[id];
        if self.runtime != Some(self.files[mutation.file].module)
            || self
                .source(mutation.file)
                .module_site(mutation.root.token)
                .and_then(|site| site.path())
                .map(|path| path.value.as_str())
                != Some("POSIX")
        {
            return Ok(None);
        }
        let Header::Module(module) = self.header(HeaderKey::Decl(import))? else {
            return Ok(None);
        };
        let exports = self.module_export_scope(*module)?;
        let handle = unique_library_name(
            self,
            LookupRequest {
                site: LookupSite {
                    scope: exports,
                    ..request.site
                },
                ..request
            },
            &[],
            bypasses,
        )?;
        Ok(handle.filter(|&def| self.files[self.defs[def].file].module == *module))
    }

    /// The checked header already owns the handle. Only issue the logical
    /// declaration identity needed by the host binding authority.
    pub(super) fn publish_foreign(&mut self, def: DefId) {
        let decl = self.defs[def];
        let file = self.files[decl.file];
        let issuer = self.foreign.issuers.entry(decl.file).or_insert_with(|| {
            DeclarationIdentityIssuer::new(
                jai_base::SourceOwnerIdentity::Instance((
                    UnitId(decl.file.to_u32()),
                    FileNamespaceId::Instance(file.instance),
                )),
                file.file,
            )
        });
        self.foreign.definitions.insert(
            def,
            issuer
                .issue()
                .expect("foreign declaration identity exhausted")
                .declaration(),
        );
    }

    pub(super) fn publish_library(
        &mut self,
        def: DefId,
        path: &[u8],
        system: bool,
        link_always: bool,
        selection: jai_check::LibrarySelection,
    ) -> Result<(), String> {
        let name = std::str::from_utf8(path).map_err(|_| "foreign library names must be UTF-8")?;
        if name.is_empty() || name.contains('\0') {
            return Err("invalid empty or NUL-containing foreign library name".into());
        }
        let decl = self.defs[def];
        let source = &self.source(decl.file).path;
        use jai_check::LibrarySelection;
        use jai_semantic_model::LibraryModifier;
        let spec = LibrarySpec {
            kind: if system {
                LibraryKind::SystemLibrary
            } else {
                LibraryKind::Library
            },
            name: name.into(),
            modifiers: link_always
                .then_some(LibraryModifier::LinkAlways)
                .into_iter()
                .chain(match selection {
                    LibrarySelection::Default => None,
                    LibrarySelection::NoDll => Some(LibraryModifier::NoDll),
                    LibrarySelection::NoStaticLibrary => Some(LibraryModifier::NoStaticLibrary),
                })
                .collect(),
            span: decl.span,
        };
        let relative = Path::new(name);
        let explicit = relative.is_absolute() || name.contains('/') || name.contains('\\');
        let filename = name.ends_with(".a")
            || name.ends_with(".so")
            || name.contains(".so.")
            || name.ends_with(".dylib")
            || (name.ends_with(".tbd")
                && self.target_spec().target().os() == jai_semantic_model::TargetOs::Macos)
            || relative.extension().is_some_and(|ext| {
                ext.eq_ignore_ascii_case("dll") || ext.eq_ignore_ascii_case("lib")
            });
        let identity = if explicit || !system {
            let mut path = source
                .parent()
                .unwrap_or_else(|| Path::new("."))
                .join(relative);
            if !system
                && self.target_spec().target().os() == jai_semantic_model::TargetOs::Windows
                && matches!(name.rsplit(['/', '\\']).next(), Some("" | "." | ".."))
            {
                return Err("expected a Windows library filename or stem".into());
            }
            let mut import_library = false;
            if selection == LibrarySelection::NoStaticLibrary
                && let Some(stem) = spec.project_stem()
            {
                // MSVC links the import library; the VM opens the DLL.
                let suffix = match self.target_spec().target().os() {
                    jai_semantic_model::TargetOs::Linux => "so",
                    jai_semantic_model::TargetOs::Windows => {
                        // Preserve the usual provider lookup, but defer the external
                        // import-library choice until all build actions have run.
                        import_library = !system;
                        "lib"
                    },
                    jai_semantic_model::TargetOs::Macos => "dylib",
                    jai_semantic_model::TargetOs::Wasm => {
                        return Err("target does not support shared libraries".into());
                    },
                };
                path.set_file_name(format!("{stem}.{suffix}"));
            }
            match self
                .provider_inputs
                .recognize_library_path(&path)
                .map_err(|error| error.to_string())?
            {
                Some(provider) => ResolvedLibraryRequest::Bundled(provider),
                None if import_library => {
                    path.set_extension("");
                    ResolvedLibraryRequest::External(LinkerLibraryIdentity::ImportLibrary(path))
                },
                // Keep the search order in the request key: provenance may
                // otherwise be taken from an unused plain declaration.
                None if !system
                    && selection == LibrarySelection::NoDll
                    && spec.project_stem().is_some() =>
                {
                    ResolvedLibraryRequest::External(LinkerLibraryIdentity::PreferArchive(path))
                },
                None => ResolvedLibraryRequest::External(LinkerLibraryIdentity::Path(path)),
            }
        } else if filename {
            ResolvedLibraryRequest::External(LinkerLibraryIdentity::SystemFilename(name.into()))
        } else {
            ResolvedLibraryRequest::External(LinkerLibraryIdentity::LogicalName(name.into()))
        };
        let declaration = jai_base::DiagnosticSourceSpan::new(
            Arc::clone(self.source_capture(decl.file)),
            decl.span,
        )
        .map_err(|error| error.to_string())?;
        self.foreign
            .provenance
            .entry(identity.clone())
            .and_modify(|previous| {
                if def.to_u32() < previous.to_u32() {
                    *previous = def;
                }
            })
            .or_insert(def);
        self.foreign.libraries.insert(def, Library {
            identity,
            spec,
            declaration,
        });
        Ok(())
    }

    /// A library header is ready only after its request has been published.
    pub(super) fn selected_library(&self, handle: LibraryHandle) -> &Library {
        &self.foreign.libraries[&handle.definition()]
    }

    pub(super) fn selected_foreign_authority(
        &self,
        foreign: DefId,
    ) -> Option<ForeignAuthority<'_>> {
        let Header::Procedure(header) = self.header(HeaderKey::Decl(foreign)).ok()? else {
            return None;
        };
        let handle = header.foreign()?.library?;
        let library = self.selected_library(handle);
        let decl = self.defs[handle.definition()];
        Some(ForeignAuthority {
            procedure_source: self.source_capture(self.defs[foreign].file),
            procedure_definition: self.foreign.definitions[&foreign],
            library_provider: self.provider(decl.file, decl.span, handle.definition().to_u32()),
            library_source: library.declaration.source(),
            specification: Some(&library.spec),
        })
    }

    /// The sealed graph determines linkage. A workspace slot is useful for
    /// diagnostics only if it still names the very declaration on the edge.
    fn symbol_site(
        &self,
        provider: &ExecutableProviderDeclaration,
    ) -> Option<jai_base::SourceAnchor> {
        let slot = provider.declaration_slot;
        let decl = self.defs.as_slice().get(slot as usize)?;
        (self.provider(decl.file, decl.span, slot) == *provider).then(|| jai_base::SourceAnchor {
            file: self.files[decl.file].file,
            span: decl.span,
        })
    }

    fn library_requirement(
        &self,
        identity: &ResolvedLibraryRequest,
        handle: Option<DefId>,
    ) -> LibraryRequirement {
        let decl = handle.map(|id| self.defs[id]);
        LibraryRequirement {
            identity: identity.clone(),
            spec: handle.map(|id| self.foreign.libraries[&id].spec.clone()),
            file: decl.map_or(FileId(0), |decl| self.files[decl.file].file),
            span: decl.map_or(TextRange::new(0, 0), |decl| decl.span),
            declaration: handle.map(DefId::to_u32),
            symbols: Default::default(),
        }
    }

    pub(crate) fn native_libraries(
        &self,
        program: &jai_jir::CertifiedJirProgram,
    ) -> Vec<LibraryRequirement> {
        let mut rows: Vec<LibraryRequirement> = Vec::new();
        let mut lookup = Map::default();
        for (symbol, binding) in program.native_external_symbols() {
            let Some(binding) = binding else { continue };
            let identity = binding.library;
            let index = *lookup.entry(identity).or_insert_with(|| {
                let index = rows.len();
                let handle = self.foreign.provenance.get(identity).copied();
                rows.push(self.library_requirement(identity, handle));
                index
            });
            rows[index].require_symbol(symbol, self.symbol_site(binding.declaration));
        }
        let mut always: Vec<_> = self
            .foreign
            .libraries
            .iter()
            .filter(|(_, library)| library.spec.link_always())
            .collect();
        always.sort_unstable_by_key(|(def, _)| def.to_u32());
        for (&def, library) in always {
            if let Some(&index) = lookup.get(&library.identity) {
                // The canonical declaration for a used identity need not be
                // the one that forced it into the link.
                let spec = rows[index].spec.get_or_insert_with(|| library.spec.clone());
                if !spec.link_always() {
                    spec.modifiers
                        .push(jai_semantic_model::LibraryModifier::LinkAlways);
                }
                continue;
            }
            // Preserve explicit repetitions among always-only inputs. Only
            // a used input in `lookup` can satisfy a forced declaration.
            rows.push(self.library_requirement(&library.identity, Some(def)));
        }
        rows
    }
}
