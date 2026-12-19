//! Project source identities once per module and attach LLVM-owned debug metadata.

use std::borrow::Cow;

use jai_base::DebugDocumentId;
use jai_jir::{
    DebugProjection, DebugScopeId, DebugScopeKind, DebugSourceLocation, DebugSourcePosition,
    DebugSourceView, DebugVariableBinding, DebugVariableKind, PreparedNativeDebug,
};
use jai_llvm::{
    CompileUnit, DebugEmission, DebugExpression, DebugFile, DebugGlobal, DebugLocalScope,
    DebugLocation, DebugSubprogram, DebugType, DebugVariable, DiBuilder, ModuleFlagBehavior,
    Subprogram,
};

use super::*;

mod constants;
mod types;

pub(crate) use constants::{DebugConstantOperand, DebugConstantValue};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum DebugEmissionSite {
    Instruction(jai_jir::InstId),
    Terminator(jai_jir::BlockId),
}

#[derive(Clone, Copy)]
enum SubprogramKind {
    Procedure,
    EntryWrapper,
    Expansion,
}

fn has_debug_source_rows(function: &Function) -> bool {
    !function.source_map.is_empty()
        || function.blocks.iter().any(|block| {
            block.terminator.is_some() && block.terminator_metadata().debug_location.is_some()
        })
}

const DW_OP_DEREF: u64 = 0x06;
const DW_OP_PLUS_UCONST: u64 = 0x23;

/// All units share the module's resolved type graph. Each LLVM builder owns
/// its own list of globals, subprograms and their retained locals.
struct Unit<'m, 'ctx> {
    di: DiBuilder<'m, 'ctx>,
    node: CompileUnit<'m, 'ctx>,
}

#[derive(Clone)]
struct GlobalRow<'e> {
    global: &'e jai_jir::DebugGlobal,
    name: Cow<'e, str>,
    doc: DebugDocumentId,
    line: u32,
}

/// The DWARF debugger's static namespace is a compile unit, not DW_AT_decl_file.
/// Index only collisions across documents. Every object with such frames
/// must refer to the same storage, even if a different object defines it.
#[derive(Default)]
pub(crate) struct GlobalScopes<'e> {
    all: Vec<GlobalRow<'e>>,
    private: BTreeMap<DebugDocumentId, Vec<GlobalRow<'e>>>,
}

impl<'e> GlobalScopes<'e> {
    pub(crate) fn prepare(
        emitter: &'e LlvmModuleEmitter<'_>,
        bodies: impl Iterator<Item = &'e Function> + Clone,
    ) -> Result<Self, CodegenError> {
        if emitter.debug_format.is_none() {
            return Ok(Self::default());
        }
        // Most programs define all of their global storage. Avoid walking
        // every place in the program on the serial path for those programs.
        let externals = std::cell::LazyCell::new(|| {
            bodies
                .clone()
                .flat_map(|function| function.places.iter())
                .filter_map(|place| {
                    if let PlaceRoot::External { symbol, .. } = &place.root {
                        Some(symbol.as_str())
                    } else {
                        None
                    }
                })
                .collect::<BTreeSet<_>>()
        });
        let globals = bodies
            .clone()
            .filter(|body| body.flags.debug)
            .flat_map(|body| &body.debug_globals)
            .chain(&emitter.debug_globals)
            .filter(|global| global.is_definition || externals.contains(global.symbol.as_str()));
        let mut contexts = globals
            .clone()
            .filter_map(|g| g.declared_at.context().cloned())
            .peekable();
        let view = contexts
            .peek()
            .is_some()
            .then(|| DebugSourceView::new(contexts, &emitter.debug_origins))
            .transpose()
            .map_err(|error| invalid(error.to_string()))?;
        let mut ordered = BTreeMap::new();
        let reserved = std::cell::LazyCell::new(|| {
            globals
                .clone()
                .map(|global| global.name.to_ascii_lowercase())
                .collect::<BTreeSet<_>>()
        });
        for global in globals.clone() {
            let declared = match &global.declared_at {
                DebugSourcePosition::Source(source) => source,
                position => {
                    &view
                        .as_ref()
                        .expect("projected global")
                        .project(position)
                        .map_err(|error| invalid(error.to_string()))?
                        .primary
                },
            };
            let (doc, line, _) = coordinates(emitter, declared)?;
            let key = (
                &global.name,
                &global.symbol,
                doc,
                global.declared_at.span().range,
            );
            let row = GlobalRow {
                global,
                doc,
                line,
                name: Cow::Borrowed(&global.name),
            };
            if let Some(previous) = ordered.insert(key, row)
                && (previous.global.ty != global.ty
                    || previous.global.is_definition != global.is_definition)
            {
                return Err(invalid(format!(
                    "conflicting debug declarations for {}",
                    global.symbol
                )));
            }
        }
        let mut all = ordered.into_values().collect::<Vec<_>>();
        let mut definitions = BTreeSet::new();
        let mut private = BTreeMap::<_, Vec<_>>::new();
        // CDB resolves even file statics by module-wide name. Assign aliases
        // before partitioning; a basename or document alone cannot distinguish
        // repeated instances. Reserve authored spellings, including exports.
        let codeview = emitter.debug_format == Some(DebugFormat::CodeView);
        let mut ordinal = 0_usize;
        for group in all.chunk_by_mut(|a, b| a.global.name == b.global.name) {
            let collision = group.iter().any(|row| row.doc != group[0].doc);
            let ambiguous = group.len() > 1;
            for row in group {
                let global = row.global;
                if !global.is_definition {
                    continue;
                }
                if !definitions.insert(&global.symbol) {
                    return Err(invalid(format!(
                        "global debug identity `{}` has conflicting definitions",
                        global.symbol
                    )));
                }
                if emitter.global_exports.contains_key(&global.symbol) {
                    continue;
                }
                if codeview {
                    if ambiguous {
                        let path = &emitter
                            .debug_documents
                            .get(row.doc)
                            .expect("resolved debug document")
                            .path;
                        let stem = path
                            .file_stem()
                            .and_then(|s| s.to_str())
                            .filter(|s| s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'))
                            .unwrap_or("file");
                        loop {
                            ordinal += 1;
                            let alias = format!("{}__{stem}_{ordinal}", global.name);
                            if !reserved.contains(&alias.to_ascii_lowercase()) {
                                row.name = Cow::Owned(alias);
                                break;
                            }
                        }
                    }
                } else if collision {
                    // Only DWARF requires a copy in each frame's compile unit.
                    private.entry(row.doc).or_default().push(row.clone());
                }
            }
        }
        Ok(Self { all, private })
    }
}

fn coordinates(
    emitter: &LlvmModuleEmitter<'_>,
    source: &jai_base::DiagnosticSourceSpan,
) -> Result<(DebugDocumentId, u32, u32), CodegenError> {
    let doc = emitter
        .debug_documents
        .resolve(source.source())
        .map_err(|error| invalid(error.to_string()))?;
    let position = source.source().source.lines.position(source.range().start);
    // LLVM has 16 bits for a one-based byte column. An unrepresentable
    // position is unknown, not a wrapped offset into another expression.
    let column = u16::try_from(position.column + 1).unwrap_or(0);
    Ok((doc, position.line + 1, u32::from(column)))
}

pub(super) fn source_file<'m, 'ctx>(
    di: &DiBuilder<'m, 'ctx>,
    path: &Path,
) -> Result<DebugFile<'m, 'ctx>, CodegenError> {
    Ok(di.create_file_bytes(&jai_base::path_to_bytes(path), b"")?)
}

pub(super) struct DebugEmitter<'e, 'a, 'm, 'ctx> {
    emitter: &'e LlvmModuleEmitter<'a>,
    primary: Unit<'m, 'ctx>,
    expressions: Expressions<'m, 'ctx>,
    view: DebugSourceView<'e>,
    files: BTreeMap<DebugDocumentId, DebugFile<'m, 'ctx>>,
    next_scope: std::cell::Cell<usize>,
    file_scopes: std::cell::RefCell<BTreeMap<(usize, DebugDocumentId), DebugLocalScope<'m, 'ctx>>>,
    units: BTreeMap<DebugDocumentId, Unit<'m, 'ctx>>,
    types: BTreeMap<TypeId, DebugType<'m, 'ctx>>,
    origins: Vec<LocatedScope<'m, 'ctx>>,
    projections: BTreeMap<&'e str, (Option<SubprogramKind>, Cow<'e, DebugProjection>)>,
    globals: Vec<GlobalRow<'e>>,
    owns_data: bool,
}

#[derive(Clone, Copy)]
struct LocatedScope<'m, 'ctx> {
    id: usize,
    scope: DebugLocalScope<'m, 'ctx>,
    file: DebugDocumentId,
    // Lexical blocks can name a different document than their subprogram.
    unit: DebugDocumentId,
    // The outermost inlinedAt must belong to the function, not an expansion.
    in_function: bool,
}

#[derive(Clone, Copy)]
pub(super) struct Variable<'m, 'ctx> {
    pub(super) node: DebugVariable<'m, 'ctx>,
    pub(super) loc: DebugLocation<'m, 'ctx>,
}

pub(super) struct AddressSpill<'m, 'ctx> {
    pub(super) expression: DebugExpression<'m, 'ctx>,
    pub(super) reload_parameter: bool,
}

pub(super) enum DebugEvent<'m, 'ctx> {
    Unavailable(Variable<'m, 'ctx>),
    Place(PlaceId, Option<AddressSpill<'m, 'ctx>>, Variable<'m, 'ctx>),
    Constant(DebugConstantValue, Variable<'m, 'ctx>),
}

/// Prologue calls need a scope before parameter transport has chosen the homes
/// that determine how to describe the parameters.
pub(super) struct FunctionScope<'d, 'm, 'ctx> {
    pub(super) subprogram: Subprogram<'m, 'ctx>,
    pub(super) unattributed: DebugLocation<'m, 'ctx>,
    root: LocatedScope<'m, 'ctx>,
    projected: &'d DebugProjection,
}

pub(super) struct FunctionDebug<'m, 'ctx> {
    pub(super) unattributed: DebugLocation<'m, 'ctx>,
    pub(super) locations: BTreeMap<u32, DebugLocation<'m, 'ctx>>,
    terminators: BTreeMap<u32, DebugLocation<'m, 'ctx>>,
    pub(super) entry: Vec<(ValueId, Option<PlaceId>, Variable<'m, 'ctx>)>,
    pub(super) before: BTreeMap<DebugEmissionSite, Vec<DebugEvent<'m, 'ctx>>>,
    pub(super) after: BTreeMap<u32, Vec<DebugEvent<'m, 'ctx>>>,
    pub(super) expressions: Expressions<'m, 'ctx>,
}

#[derive(Clone, Copy)]
pub(super) struct Expressions<'m, 'ctx> {
    pub(super) empty: DebugExpression<'m, 'ctx>,
    pub(super) indirect_home: Option<DebugExpression<'m, 'ctx>>,
    pub(super) deref: DebugExpression<'m, 'ctx>,
}

impl<'m, 'ctx> FunctionDebug<'m, 'ctx> {
    pub(super) fn terminator(&self, block: jai_jir::BlockId) -> DebugLocation<'m, 'ctx> {
        self.terminators
            .get(&block.0)
            .copied()
            .unwrap_or(self.unattributed)
    }
}

impl<'e, 'a, 'm, 'ctx> DebugEmitter<'e, 'a, 'm, 'ctx> {
    pub(super) fn new(
        native: &TypeCache<'e, 'a, 'ctx>,
        module: &'m Module<'ctx>,
        functions: &[(&'e str, LlvmEmissionFunction<'e>)],
        prepared: Option<&'e PreparedNativeDebug<'_>>,
        partition: Option<Partition<'e>>,
        output: LlvmOutputFormat<'_>,
    ) -> Result<Option<Self>, CodegenError> {
        let emitter = native.emitter;
        let Some(format) = emitter.debug_format else {
            return Ok(None);
        };
        let owner = partition.is_none_or(|part| part.index == 0);
        let mut projections = BTreeMap::new();
        let mut positions = Vec::new();
        let mut roots = Vec::new();
        let local;
        let scopes = if let Some(part) = partition {
            part.debug_globals
        } else {
            local =
                GlobalScopes::prepare(emitter, functions.iter().map(|(_, body)| body.function()))?;
            &local
        };
        for (name, body) in functions {
            let function = body.function();
            if !function.flags.debug {
                continue;
            }
            let projection = if let Some(prepared) = prepared {
                Cow::Borrowed(
                    prepared
                        .projection(name)
                        .ok_or_else(|| invalid("prepared direct debug body missing"))?,
                )
            } else {
                Cow::Owned(
                    DebugProjection::new(function, emitter.debug_for_expansions)
                        .map_err(invalid)?,
                )
            };
            roots.extend(projection.variables.iter().map(|row| row.ty));
            let signature = &function.signatures[&function.signature];
            roots.extend(
                signature
                    .parameters
                    .iter()
                    .chain(&signature.returns)
                    .copied(),
            );
            // LLVM needs a caller scope and a call location to preserve main's
            // lines when it inlines main. Other rowless bodies (e.g. generated
            // initializers) still have no frame, even with a definition span.
            let kind = if let LlvmEmissionFunction::Certified(view) = body
                && matches!(
                    view.key().identity().origin,
                    jai_jir::ExecutableBodyOrigin::GeneratedEntryWrapper { .. }
                )
                && function.debug_definition.is_some()
            {
                Some(SubprogramKind::EntryWrapper)
            } else if has_debug_source_rows(function) {
                Some(SubprogramKind::Procedure)
            } else {
                None
            };
            if kind.is_some() {
                positions.extend(function.debug_definition.iter());
            }
            projections.insert(*name, (kind, projection));
        }
        positions.extend(
            projections
                .values()
                .flat_map(|(_, projection)| projection.positions()),
        );
        if positions.is_empty() && (!owner || scopes.all.is_empty()) {
            return Ok(None);
        }
        let view = DebugSourceView::new(
            positions.iter().filter_map(|p| p.context().cloned()),
            &emitter.debug_origins,
        )
        .map_err(|error| invalid(error.to_string()))?;
        let snapshots = view
            .snapshots(positions)
            .map_err(|error| invalid(format!("invalid owned debug coordinates: {error}")))?;
        let mut documents = snapshots
            .iter()
            .map(|source| {
                emitter
                    .debug_documents
                    .resolve(source)
                    .map_err(|error| invalid(error.to_string()))
            })
            .collect::<Result<BTreeSet<_>, _>>()?;
        let globals = if owner {
            documents.extend(scopes.all.iter().map(|row| row.doc));
            scopes.all.clone()
        } else {
            documents
                .iter()
                .filter_map(|doc| scopes.private.get(doc))
                .flatten()
                .cloned()
                .collect()
        };
        roots.extend(globals.iter().map(|row| row.global.ty));
        let di = module.di_builder()?;
        let mut files = BTreeMap::new();
        for doc in documents {
            let path = &emitter
                .debug_documents
                .get(doc)
                .expect("resolved debug document")
                .path;
            files.insert(doc, source_file(&di, path)?);
        }
        let Some((&primary, &first_file)) = files
            .iter()
            .find(|(doc, _)| !scopes.private.contains_key(doc))
            .or_else(|| files.first_key_value())
        else {
            return Ok(None);
        };
        let producer = emitter.llvm_debug_version.map_or_else(
            jai_base::compiler_build_description,
            |(major, minor, patch)| {
                format!(
                    "{} (using LLVM {major}.{minor}.{patch})",
                    jai_base::compiler_build_description()
                )
            },
        );
        let node = di.create_compile_unit(
            first_file,
            &producer,
            emitter.optimized,
            DebugEmission::Full,
        )?;
        // File listings need .file/.loc on COFF too. Only change the module
        // flag, not the debug policy used to generate the executable's code.
        // A Dwarf Version flag alongside CodeView asks LLVM to emit *both*.
        let records = if matches!(output, LlvmOutputFormat::SourceAssembly(..)) {
            DebugFormat::Dwarf
        } else {
            format
        };
        let (flag, version) = match records {
            DebugFormat::CodeView => ("CodeView", 1),
            DebugFormat::Dwarf => {
                use jai_semantic_model::Target;
                // Match Darwin clang's DWARF 4 for dsymutil. On wasm, avoid
                // DWARF 5 indexed strings that wasm-ld may not relocate.
                let version = match emitter.target.physical() {
                    Target::Wasm64 | Target::MacosX64 | Target::MacosArm64 => 4,
                    Target::LinuxX64
                    | Target::LinuxArm64
                    | Target::WindowsX64
                    | Target::WindowsArm64 => 5,
                };
                ("Dwarf Version", version)
            },
        };
        module.add_module_flag(ModuleFlagBehavior::Warning, flag, version)?;
        module.add_module_flag(
            ModuleFlagBehavior::Warning,
            "Debug Info Version",
            module.debug_metadata_version(),
        )?;
        let types = types::build_types(native, &di, first_file, roots)?;
        let mut units = BTreeMap::new();
        for (&doc, &file) in &files {
            if doc != primary && scopes.private.contains_key(&doc) {
                let di = di.additional_unit_builder()?;
                let node = di.create_compile_unit(
                    file,
                    &producer,
                    emitter.optimized,
                    DebugEmission::Full,
                )?;
                units.insert(doc, Unit { di, node });
            }
        }
        let deref = di.create_expression(&[DW_OP_DEREF])?;
        let mut debug = Self {
            emitter,
            expressions: Expressions {
                empty: di.create_expression(&[])?,
                deref,
                indirect_home: if emitter.optimized || emitter.is_wasm64() {
                    None
                } else if format == DebugFormat::CodeView {
                    Some(deref)
                } else {
                    Some(di.create_expression(&[DW_OP_DEREF, DW_OP_DEREF])?)
                },
            },
            primary: Unit { di, node },
            view,
            files,
            units,
            next_scope: Default::default(),
            file_scopes: Default::default(),
            types,
            origins: Vec::new(),
            projections,
            globals,
            owns_data: owner,
        };
        let mut origin_definitions = BTreeMap::new();
        for origin in emitter.debug_origins.iter() {
            let source = debug
                .view
                .origin_source(origin)
                .map_err(|error| invalid(error.to_string()))?;
            let (doc, line, _) = coordinates(emitter, &source)?;
            let key = (doc, source.range(), origin.name.as_str());
            if let Some(&scope) = origin_definitions.get(&key) {
                debug.origins.push(scope);
                continue;
            }
            let node = debug.subprogram(&origin.name, doc, line, SubprogramKind::Expansion, &[])?;
            let scope = LocatedScope {
                id: debug.scope_id(),
                scope: node.local_scope(),
                file: doc,
                unit: doc,
                in_function: false,
            };
            origin_definitions.insert(key, scope);
            debug.origins.push(scope);
        }
        Ok(Some(debug))
    }

    pub(super) fn finish(self) {
        for unit in self.units.into_values() {
            unit.di.finalize();
        }
        self.primary.di.finalize();
    }

    fn unit(&self, doc: DebugDocumentId) -> &Unit<'m, 'ctx> {
        self.units.get(&doc).unwrap_or(&self.primary)
    }

    pub(super) fn records(&self) -> &DiBuilder<'m, 'ctx> {
        &self.primary.di
    }

    fn locate(
        &self,
        position: &DebugSourcePosition,
    ) -> Result<(DebugDocumentId, u32, u32), CodegenError> {
        let source = self
            .view
            .project(position)
            .map_err(|error| invalid(error.to_string()))?
            .primary;
        coordinates(self.emitter, &source)
    }

    fn subprogram(
        &self,
        name: &str,
        doc: DebugDocumentId,
        line: u32,
        kind: SubprogramKind,
        params: &[Option<DebugType<'m, 'ctx>>],
    ) -> Result<Subprogram<'m, 'ctx>, CodegenError> {
        let (line, local, flags) = match kind {
            SubprogramKind::Procedure => (line, false, 0),
            SubprogramKind::Expansion => (line, true, 0),
            SubprogramKind::EntryWrapper => (0, false, DebugSubprogram::FLAG_ARTIFICIAL),
        };
        let file = self.files[&doc];
        let ty = self.primary.di.create_subroutine_type(file, params, 0)?;
        Ok(self.unit(doc).di.create_subprogram(&DebugSubprogram {
            name,
            linkage_name: "",
            scope: file.scope(),
            file,
            line,
            scope_line: line,
            ty,
            local,
            definition: true,
            optimized: self.emitter.optimized,
            flags,
        })?)
    }

    fn scope_id(&self) -> usize {
        let id = self.next_scope.get();
        self.next_scope.set(id + 1);
        id
    }

    fn scope_file(
        &self,
        scope: LocatedScope<'m, 'ctx>,
        doc: DebugDocumentId,
    ) -> Result<DebugLocalScope<'m, 'ctx>, CodegenError> {
        if scope.file == doc {
            Ok(scope.scope)
        } else {
            let mut scopes = self.file_scopes.borrow_mut();
            let key = (scope.id, doc);
            if let Some(node) = scopes.get(&key) {
                return Ok(*node);
            }
            let node =
                self.primary
                    .di
                    .create_lexical_block_file(scope.scope, self.files[&doc], 0)?;
            scopes.insert(key, node);
            Ok(node)
        }
    }

    fn location(
        &self,
        position: &DebugSourcePosition,
        root: LocatedScope<'m, 'ctx>,
        scope: LocatedScope<'m, 'ctx>,
        chain: &[jai_jir::DebugInlineLocation],
        scopes: &BTreeMap<DebugScopeId, LocatedScope<'m, 'ctx>>,
    ) -> Result<(DebugLocation<'m, 'ctx>, LocatedScope<'m, 'ctx>), CodegenError> {
        let (doc, line, column) = self.locate(position)?;
        let mut parent = None;
        let mut effective = scope;
        if chain.is_empty() {
            for id in self
                .view
                .origin_indices(position)
                .map_err(|error| invalid(error.to_string()))?
            {
                let (file, call_line, call_column) =
                    self.locate(&self.emitter.debug_origins[id].call_site)?;
                parent = Some(self.primary.di.create_debug_location(
                    call_line,
                    call_column,
                    self.scope_file(effective, file)?,
                    parent,
                )?);
                effective = self.origins[id];
            }
        } else {
            for call in chain.iter().rev() {
                let (file, call_line, call_column) = self.locate(&call.position)?;
                let caller = call
                    .scope
                    .and_then(|id| scopes.get(&id).copied())
                    .filter(|row| parent.is_some() || row.in_function)
                    .unwrap_or(root);
                parent = Some(self.primary.di.create_debug_location(
                    call_line,
                    call_column,
                    self.scope_file(caller, file)?,
                    parent,
                )?);
            }
        }
        Ok((
            self.primary.di.create_debug_location(
                line,
                column,
                self.scope_file(effective, doc)?,
                parent,
            )?,
            effective,
        ))
    }

    pub(super) fn function_scope(
        &self,
        name: &str,
        function: &Function,
    ) -> Result<Option<FunctionScope<'_, 'm, 'ctx>>, CodegenError> {
        let Some((Some(kind), projected)) = self.projections.get(name) else {
            return Ok(None);
        };
        let position = function
            .debug_definition
            .as_ref()
            .or_else(|| {
                projected
                    .source_map
                    .first()
                    .map(|row| &row.location.position)
            })
            .or_else(|| {
                projected
                    .terminator_locations
                    .values()
                    .next()
                    .map(|loc| &loc.position)
            });
        let (doc, line) = if let Some(position) = position {
            let (doc, line, _) = self.locate(position)?;
            (doc, line)
        } else {
            (*self.files.keys().next().expect("debug file"), 1)
        };
        let signature = &function.signatures[&function.signature];
        let params = std::iter::once(
            signature
                .returns
                .first()
                .and_then(|ty| self.types.get(ty).copied()),
        )
        .chain(
            signature
                .parameters
                .iter()
                .map(|ty| self.types.get(ty).copied()),
        )
        .chain(signature.variadic.then_some(None))
        .collect::<Vec<_>>();
        let subprogram = self.subprogram(
            function.debug_name.as_deref().unwrap_or(name),
            doc,
            line,
            *kind,
            &params,
        )?;
        let root = LocatedScope {
            id: self.scope_id(),
            scope: subprogram.local_scope(),
            file: doc,
            unit: doc,
            in_function: true,
        };
        let unattributed = self
            .primary
            .di
            .create_debug_location(0, 0, root.scope, None)?;
        Ok(Some(FunctionScope {
            subprogram,
            unattributed,
            root,
            projected,
        }))
    }

    pub(super) fn function(
        &self,
        function: &Function,
        scope: FunctionScope<'_, 'm, 'ctx>,
        incoming_home: impl Fn(ValueId, PlaceId) -> bool,
    ) -> Result<FunctionDebug<'m, 'ctx>, CodegenError> {
        let FunctionScope {
            unattributed,
            root,
            projected,
            ..
        } = scope;
        let mut scopes = BTreeMap::new();
        let source_scopes = projected
            .scopes
            .iter()
            .map(|row| (row.id, row))
            .collect::<BTreeMap<_, _>>();
        let mut chain = Vec::new();
        for row in &projected.scopes {
            let mut cursor = Some(row.id);
            while let Some(id) = cursor.filter(|id| !scopes.contains_key(id)) {
                let Some(row) = source_scopes.get(&id) else {
                    break;
                };
                chain.push(*row);
                cursor = row.parent;
            }
            for row in chain.drain(..).rev() {
                let (doc, line, column) = self.locate(&row.location)?;
                let node = match &row.kind {
                    DebugScopeKind::Lexical => {
                        let parent: LocatedScope<'_, '_> = row
                            .parent
                            .and_then(|id| scopes.get(&id).copied())
                            .unwrap_or(root);
                        LocatedScope {
                            id: self.scope_id(),
                            scope: self.primary.di.create_lexical_block(
                                parent.scope,
                                self.files[&doc],
                                line,
                                column,
                            )?,
                            file: doc,
                            unit: parent.unit,
                            in_function: parent.in_function,
                        }
                    },
                    DebugScopeKind::Expansion { name, .. } => LocatedScope {
                        id: self.scope_id(),
                        scope: self
                            .subprogram(name, doc, line, SubprogramKind::Expansion, &[])?
                            .local_scope(),
                        file: doc,
                        unit: doc,
                        in_function: false,
                    },
                };
                scopes.insert(row.id, node);
            }
        }
        let location = |row: &DebugSourceLocation| {
            let scope = row
                .scope
                .and_then(|id| scopes.get(&id).copied())
                .unwrap_or(root);
            let inline = row
                .scope
                .and_then(|id| source_scopes.get(&id))
                .map_or(&[][..], |row| row.inlined_at.as_slice());
            self.location(&row.position, root, scope, inline, &scopes)
                .map(|(loc, _)| loc)
        };
        let locations = projected
            .source_map
            .iter()
            .map(|row| Ok((row.instruction.0, location(&row.location)?)))
            .collect::<Result<BTreeMap<_, _>, CodegenError>>()?;
        let terminators = projected
            .terminator_locations
            .iter()
            .map(|(id, row)| Ok((id.0, location(row)?)))
            .collect::<Result<_, CodegenError>>()?;
        let mut dbg = FunctionDebug {
            unattributed,
            locations,
            terminators,
            entry: Vec::new(),
            before: BTreeMap::new(),
            after: BTreeMap::new(),
            expressions: self.expressions,
        };
        let allocations = function
            .instructions
            .iter()
            .filter_map(|instruction| {
                if let InstructionKind::AllocStack { place } = instruction.kind {
                    Some((place, instruction.id.0))
                } else {
                    None
                }
            })
            .collect::<BTreeMap<_, _>>();
        for binding in &projected.variables {
            let Some(&ty) = self.types.get(&binding.ty) else {
                continue;
            };
            let (file, line, _) = self.locate(&binding.declared_at)?;
            let file = self.files[&file];
            let scope = binding
                .scope
                .and_then(|id| scopes.get(&id).copied())
                .unwrap_or(root);
            let inline = binding
                .scope
                .and_then(|id| source_scopes.get(&id))
                .map_or(&[][..], |row| row.inlined_at.as_slice());
            let (loc, effective) = if matches!(binding.binding, DebugVariableBinding::Storage {
                kind: DebugVariableKind::Parameter { .. },
                ..
            }) {
                (unattributed, root)
            } else {
                self.location(&binding.declared_at, root, scope, inline, &scopes)?
            };
            let di = &self.unit(effective.unit).di;
            match binding.binding {
                DebugVariableBinding::Storage {
                    place,
                    kind,
                    available_after,
                } => {
                    // A computed address may live only in a volatile register.
                    // Save the address, never a snapshot of the aliased value.
                    let indirect = match kind {
                        DebugVariableKind::Parameter { incoming_value, .. } => {
                            incoming_home(incoming_value, place)
                        },
                        DebugVariableKind::Local if self.expressions.indirect_home.is_some() => {
                            let home = &function.places[place.0 as usize];
                            matches!(home.root, PlaceRoot::Pointer { .. })
                                || home.projections.iter().any(|step| {
                                    matches!(
                                        step,
                                        Projection::Index { .. } | Projection::Dereference { .. }
                                    )
                                })
                        },
                        DebugVariableKind::Local => false,
                    };
                    // CodeView describes the home pointer itself, including when
                    // it stays in a register. DWARF preserves the source type.
                    let pointer =
                        indirect && self.emitter.debug_format == Some(DebugFormat::CodeView);
                    let spill =
                        self.expressions
                            .indirect_home
                            .filter(|_| indirect)
                            .map(|expression| AddressSpill {
                                expression,
                                reload_parameter: pointer
                                    && matches!(kind, DebugVariableKind::Parameter { .. }),
                            });
                    let ty = if pointer {
                        self.pointer_type(di, ty)?
                    } else {
                        ty
                    };
                    let node = match kind {
                        DebugVariableKind::Parameter { argument_index, .. } => di
                            .create_parameter_variable(
                                effective.scope,
                                file,
                                &binding.name,
                                line,
                                ty,
                                argument_index,
                            )?,
                        DebugVariableKind::Local => di.create_auto_variable(
                            effective.scope,
                            file,
                            &binding.name,
                            line,
                            ty,
                            0,
                        )?,
                    };
                    let variable = Variable { node, loc };
                    if let DebugVariableKind::Parameter { incoming_value, .. } = kind {
                        dbg.entry
                            .push((incoming_value, pointer.then_some(place), variable));
                    } else if let Some(&allocation) = allocations.get(&place) {
                        dbg.after
                            .entry(allocation)
                            .or_default()
                            .push(DebugEvent::Unavailable(variable));
                    }
                    // Without a spill, the CodeView entry record already tracks
                    // the reused home pointer. An object update would dereference it.
                    if let Some(site) = available_after
                        && (!pointer || spill.is_some())
                    {
                        dbg.after
                            .entry(site.0)
                            .or_default()
                            .push(DebugEvent::Place(place, spill, variable));
                    }
                },
                DebugVariableBinding::Constant { constant } => {
                    let node =
                        di.create_auto_variable(effective.scope, file, &binding.name, line, ty, 0)?;
                    let variable = Variable { node, loc };
                    let in_scope = |mut current| loop {
                        if current == binding.scope {
                            break true;
                        }
                        let Some(id) = current else { break false };
                        current = source_scopes.get(&id).and_then(|row| row.parent);
                    };
                    let first = projected
                        .source_map
                        .iter()
                        .find(|row| in_scope(row.location.scope))
                        .map(|row| DebugEmissionSite::Instruction(row.instruction))
                        .or_else(|| {
                            projected
                                .terminator_locations
                                .iter()
                                .find(|(_, loc)| in_scope(loc.scope))
                                .map(|(&id, _)| DebugEmissionSite::Terminator(id))
                        });
                    if let Some(site) = first
                        && let Some(parts) =
                            self.emitter.debug_constant_values(constant, binding.ty)?
                    {
                        dbg.before.entry(site).or_default().extend(
                            parts
                                .into_iter()
                                .map(|part| DebugEvent::Constant(part, variable)),
                        );
                    }
                },
            }
        }
        Ok(dbg)
    }

    fn pointer_type(
        &self,
        di: &DiBuilder<'m, 'ctx>,
        ty: DebugType<'m, 'ctx>,
    ) -> Result<DebugType<'m, 'ctx>, CodegenError> {
        Ok(di.create_pointer_type(
            Some(ty),
            types::bits(self.emitter.target.pointer_size())?,
            types::align_bits(self.emitter.target.pointer_align())?,
            0,
            "",
        )?)
    }

    /// Retain the Linux relocated pointer slots explicitly so debug-only
    /// external references survive global DCE.
    pub(super) fn attach_globals(
        &self,
        module: &'m Module<'ctx>,
        types: &TypeCache<'_, '_, 'ctx>,
        symbols: &NamedValues<'m, 'ctx>,
        retained: &mut Vec<Value<'m, 'ctx>>,
        image: Option<&data_image::ImagePlacement<'_>>,
    ) -> Result<(), CodegenError> {
        let e = self.emitter;
        let linux = e.target.semantic().os() == jai_semantic_model::TargetOs::Linux;
        let append = module.supports_multiple_global_debug_attachments();
        let external = if linux && append {
            self.globals
                .iter()
                .map(|row| row.global)
                .filter(|row| !row.is_definition && self.types.contains_key(&row.ty))
                .map(|row| row.symbol.as_str())
                .collect::<BTreeSet<_>>()
        } else {
            BTreeSet::new()
        };
        let mut indirect_offsets = BTreeMap::new();
        let indirect = if external.is_empty() {
            None
        } else {
            let mut ptrs = Vec::new();
            for (index, symbol) in external.into_iter().enumerate() {
                ptrs.push(
                    symbols
                        .get(&e.symbol(symbol))
                        .ok_or_else(|| invalid("external debug symbol missing"))?
                        .as_ref(),
                );
                indirect_offsets.insert(symbol, index as u64 * e.target.pointer_size());
            }
            let init = module.const_array2(types.ptr()?, &ptrs)?;
            let global = module.add_global(init.ty(), ".jai.debug.extern")?;
            global.as_value().set_linkage(Linkage::Private)?;
            global.set_global_constant(true)?;
            global.set_initializer(&init)?;
            retained.push(module.const_gep2(types.int(8)?, global.as_value(), &[
                &module.const_null(types.int(64)?)?,
            ])?);
            Some(global)
        };
        for row in &self.globals {
            let GlobalRow {
                global, doc, line, ..
            } = *row;
            let symbol = &global.symbol;
            let Some(mut ty) = self.types.get(&global.ty).copied() else {
                continue;
            };
            let mut expr = Vec::new();
            let slot;
            let storage = if !append && self.owns_data {
                // Older providers can only replace !dbg. Give each source
                // name its own pointer slot without copying the source value
                // or changing its address in the packed data image. Code-only
                // partitions already have one declaration per storage symbol.
                let Some(address) = symbols.get(&e.symbol(symbol)) else {
                    continue;
                };
                slot = module.add_global(types.ptr()?, ".jai.debug.addr")?;
                slot.as_value().set_linkage(Linkage::Private)?;
                slot.set_global_constant(true)?;
                slot.set_initializer(address)?;
                retained.push(module.const_gep2(types.int(8)?, slot.as_value(), &[
                    &module.const_null(types.int(64)?)?,
                ])?);
                if e.debug_format == Some(DebugFormat::CodeView) {
                    // CodeView ignores DW_OP_deref for globals. Describe the
                    // retained address accurately: watch *name on providers
                    // without LLVMGlobalAddMetadata, not the slot as a value.
                    ty = self.pointer_type(&self.primary.di, ty)?;
                } else {
                    expr.push(DW_OP_DEREF);
                }
                Some(slot.as_value())
            } else if !global.is_definition
                && let Some(indirect) = &indirect
            {
                let offset = indirect_offsets[symbol.as_str()];
                if offset != 0 {
                    expr.extend([DW_OP_PLUS_UCONST, offset]);
                }
                expr.push(DW_OP_DEREF);
                Some(indirect.as_value())
            } else if append
                && let Some((blob, offset)) = image.and_then(|image| image.root_location(symbol))
            {
                if offset != 0 {
                    expr.extend([DW_OP_PLUS_UCONST, offset]);
                }
                symbols.get(blob).map(Rc::as_ref)
            } else {
                symbols.get(&e.symbol(symbol)).map(Rc::as_ref)
            };
            if let Some(storage) = storage {
                let unit = self.unit(doc);
                let meta = unit.di.create_global_variable_expression(&DebugGlobal {
                    name: &row.name,
                    // This is a source variable backed by a carrier (or
                    // indirect slot), not the carrier's linker symbol. GDB
                    // indexes a C-language DIE by linkage name if provided.
                    linkage_name: "",
                    scope: unit.node.scope(),
                    file: self.files[&doc],
                    line,
                    ty,
                    local: global.is_definition && !e.global_exports.contains_key(symbol),
                    expression: self.primary.di.create_expression(&expr)?,
                    align_bits: 0,
                })?;
                storage.global_add_metadata(meta)?;
            }
        }
        Ok(())
    }
}
