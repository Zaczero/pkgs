//! Discover exactly the bodies referenced by selected roots and emitted
//! instructions, then freeze and certify the graph once for its executor.

use std::sync::Arc;

use jai_check::{DefId, FacetKey};
use jai_jir::{
    CertifiedJirProgram, ExecutableBodyIdentity, ExecutableBodyKey, ExecutableBodyOrigin,
    ExecutableGraphBuilder, ExecutableStage, FrozenSemanticImage, JirCapabilitySet,
    JirCertificationIdentity, JirRootKind, NativeProcedureExport,
};
use jai_semantic_model::FrozenTarget;
use rustc_hash::{FxHashMap, FxHashSet};

use crate::bridge::Bridge;
use crate::type_info::COMPILER_RECORD_NAMES;
use crate::{
    BodyOrder, CtfePlan, Global, GlobalInitializer, LowerError, LowerInputs, NativePlan, ReadyBody,
    TypeRemap, body, data, metadata,
};
type Result<T> = std::result::Result<T, LowerError>;

/// Prepare an image for a catalogue target's default triple and delivery.
pub fn prepare_native(plan: &NativePlan, inputs: &LowerInputs<'_>) -> Result<CertifiedJirProgram> {
    prepare_native_with_globals(
        plan,
        inputs,
        &FrozenTarget::with_layout(inputs.target),
        None,
        None,
        |_| Ok(None),
    )
}

/// Encode selected mutable roots from their final CTFE storage where supplied.
pub fn prepare_native_with_globals(
    plan: &NativePlan,
    inputs: &LowerInputs<'_>,
    target: &FrozenTarget,
    compiler_data: Option<&jai_vm::CompilerDataCapture>,
    machine: Option<&jai_vm::machine::Machine>,
    baked: impl FnMut(&str) -> Result<Option<jai_vm::machine::MachineValue>>,
) -> Result<CertifiedJirProgram> {
    let native = Native {
        plan,
        target,
        compiler_data,
        machine,
    };
    prepare(
        inputs,
        &mut crate::DescriptorPublisher::default(),
        (native, baked),
    )
    .map(|(program, _)| program)
}

pub use jai_vm::ctfe_global_symbol;

/// Lower a pure type-table query in the selected workspace's own semantic
/// image. Reflection and any initializer relocations use the normal CTFE
/// preparation path; the query has no authored bodies or guest effects of its own.
pub fn prepare_type_table(
    inputs: &LowerInputs<'_>,
    info: jai_intern::TypeId,
    selection: crate::TypeSelection<'_>,
    publisher: &mut crate::DescriptorPublisher,
) -> Result<(CertifiedJirProgram, TypeRemap)> {
    prepare(inputs, publisher, Ctfe::TypeTable(info, selection))
}

/// Prepare a compile-time call without a separate VM data image. Callers
/// running with workspace globals should use [`prepare_ctfe_with_types`].
pub fn prepare_ctfe(plan: &CtfePlan, inputs: &LowerInputs<'_>) -> Result<CertifiedJirProgram> {
    let (program, data) = prepare(
        inputs,
        &mut crate::DescriptorPublisher::default(),
        Ctfe::Call(plan.entry, CtfeInputs::Scalar),
    )?;
    if data.global_data().is_some() {
        return Err(LowerError::InvalidInput(
            "CTFE globals require their prepared VM data",
        ));
    }
    Ok(program)
}

/// Prepare an executable and its VM data, including any reached globals.
/// The result maps `Type` arguments and `Type` constants selected by the
/// executable. Use the inverse only with typed results from this VM product.
pub fn prepare_ctfe_with_types(
    plan: &CtfePlan,
    inputs: &LowerInputs<'_>,
    input_types: &[jai_intern::TypeId],
    publisher: &mut crate::DescriptorPublisher,
) -> Result<(CertifiedJirProgram, TypeRemap)> {
    prepare(
        inputs,
        publisher,
        Ctfe::Call(plan.entry, CtfeInputs::Types(input_types)),
    )
}

enum Ctfe<'a> {
    Call(FacetKey, CtfeInputs<'a>),
    TypeTable(jai_intern::TypeId, crate::TypeSelection<'a>),
}

enum CtfeInputs<'a> {
    Scalar,
    Entries(&'a [FacetKey]),
    Types(&'a [jai_intern::TypeId]),
    Arguments {
        bindings: &'a [(jai_intern::TypeId, jai_intern::ConstId)],
        ids: &'a mut Vec<jai_semantic_model::ConstId>,
        strings: &'a mut Vec<jai_intern::ConstId>,
    },
}

/// Arguments and the C string sites selected by the same lowering. Even
/// nested defaults and overlapping records have their final storage by now.
pub struct CtfeArguments {
    pub values: Vec<jai_semantic_model::ConstantValue>,
    pub strings: Vec<jai_intern::ConstId>,
}

/// Lower entry arguments in the same image as the code that consumes them.
/// The returned values can contain references to that image's constants,
/// type descriptors and Code captures; use them only with this program.
pub fn prepare_ctfe_with_arguments(
    plan: &CtfePlan,
    inputs: &LowerInputs<'_>,
    arguments: &[(jai_intern::TypeId, jai_intern::ConstId)],
    publisher: &mut crate::DescriptorPublisher,
) -> Result<(CertifiedJirProgram, TypeRemap, CtfeArguments)> {
    let mut strings = Vec::new();
    let mut ids = Vec::with_capacity(arguments.len());
    let (program, remap) = prepare(
        inputs,
        publisher,
        Ctfe::Call(plan.entry, CtfeInputs::Arguments {
            bindings: arguments,
            ids: &mut ids,
            strings: &mut strings,
        }),
    )?;
    let values = ids
        .into_iter()
        .map(|id| {
            program
                .image()
                .get_constant(id)
                .cloned()
                .ok_or(LowerError::InvalidInput(
                    "CTFE argument missing from its certified image",
                ))
        })
        .collect::<Result<_>>()?;
    Ok((program, remap, CtfeArguments { values, strings }))
}

/// One frozen image for several independently invokable CTFE entries. Each
/// entry has its own context prologue and exactly one ordinary VM activation.
/// No result or host effect is memoized.
pub fn prepare_ctfe_entries(
    entries: &[FacetKey],
    inputs: &LowerInputs<'_>,
    publisher: &mut crate::DescriptorPublisher,
) -> Result<(CertifiedJirProgram, TypeRemap)> {
    let &first = entries
        .first()
        .ok_or(LowerError::InvalidInput("empty CTFE entry set"))?;
    prepare(
        inputs,
        publisher,
        Ctfe::Call(first, CtfeInputs::Entries(entries)),
    )
}

/// Generated helpers sort after every authored file, including the last file ID.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum SelectedBodyOrder {
    Authored(BodyOrder),
    Generated { instance: u32 },
}

#[derive(Clone)]
pub(crate) struct SelectedBody {
    pub(crate) key: ExecutableBodyKey,
    pub(crate) name: String,
    pub(crate) order: SelectedBodyOrder,
}

/// Only image storage can claim an alignment stronger than the type's.
pub(crate) enum GlobalStorage {
    Image {
        index: u32,
        symbol: String,
        alignment: Option<std::num::NonZeroU64>,
    },
    External {
        symbol: String,
        library: Option<Arc<jai_jir::ExternalDataLibrary>>,
    },
    WasmImageDirectory,
}

type BakeGlobal<'a> = dyn FnMut(&str) -> Result<Option<jai_vm::machine::MachineValue>> + 'a;

pub(crate) struct Work<'a, 'i> {
    pub(crate) bridge: Bridge<'a, 'i>,
    pub(crate) graph: ExecutableGraphBuilder,
    stage: ExecutableStage,
    selected: FxHashMap<FacetKey, SelectedBody>,
    queue: Vec<FacetKey>,
    pub(crate) flow: crate::any_flow::Flow,
    baked: &'a mut BakeGlobal<'a>,
    globals: Vec<data::PreparedGlobal>,
    data_symbols: FxHashMap<String, u32>,
    debug_globals: Vec<jai_jir::DebugGlobal>,
    debug_externals: FxHashSet<DefId>,
    pub(crate) generated: Vec<SelectedBody>,
    pub(crate) trace_records: Vec<jai_vm::DataImageValue>,
    pub(crate) global_targets: Vec<data::CallableTarget>,
    pub(crate) source_lines: FxHashMap<jai_base::FileId, jai_base::LineIndex>,
    pub(crate) initializers: FxHashMap<jai_intern::TypeId, SelectedBody>,
    pub(crate) services: FxHashMap<DefId, SelectedBody>,
    pub(crate) runtime_entry: Option<SelectedBody>,
    pub(crate) context_info: Option<jai_check::ContextMemberRef>,
    pub(crate) observes_context_info: bool,
    observed_extensions: FxHashSet<u32>,
    pending_extensions: Vec<u32>,
    pub(crate) reply_allocator: Option<(jai_semantic_model::TypeId, jai_semantic_model::ConstId)>,
}

impl Work<'_, '_> {
    pub(crate) fn observe_extension(&mut self, index: u32) {
        if self.stage == ExecutableStage::CompileTime && self.observed_extensions.insert(index) {
            self.pending_extensions.push(index);
        }
    }

    pub(crate) fn global(&mut self, def: DefId) -> Result<(jai_intern::TypeId, GlobalStorage)> {
        let facts = self.bridge.inputs.facts;
        let global = facts
            .global(def)
            .ok_or(LowerError::MissingReadyFacet(FacetKey::Value(def)))?;
        let storage = if let GlobalInitializer::External { library } = &global.initializer {
            if self.stage == ExecutableStage::Runtime && self.debug_externals.insert(def) {
                let ty = self.bridge.ty(global.ty)?;
                self.record_debug_global(global, ty, false);
            }
            if library.is_none() && facts.is_wasm_image_directory(def) {
                GlobalStorage::WasmImageDirectory
            } else {
                GlobalStorage::External {
                    symbol: global.symbol.clone(),
                    library: library.clone(),
                }
            }
        } else {
            // Compile-time roots belong to one workspace, even in a shared VM.
            let symbol = self.bridge.global_symbol(&global.symbol);
            let index = self.add_global(global, &symbol)?;
            let root = &mut self.globals[index as usize];
            root.storage = facts.global_storage_key(def);
            GlobalStorage::Image {
                index,
                symbol,
                alignment: root.alignment,
            }
        };
        Ok((global.ty, storage))
    }

    fn add_file_target(&mut self, symbol: &str, key: &jai_jir::GlobalKey) -> Result<()> {
        let global = self
            .bridge
            .inputs
            .facts
            .global_by_storage_key(key)
            .filter(|global| {
                global.symbol == symbol
                    && !matches!(global.initializer, GlobalInitializer::External { .. })
            })
            .ok_or(LowerError::InvalidInput(
                "file relocation does not name its original source storage",
            ))?;
        self.add_global(global, symbol)?;
        Ok(())
    }

    fn select_retained(
        &mut self,
        targets: jai_vm::machine::RetainedTargets,
        retained_callables: &mut data::RetainedCallables,
    ) -> Result<()> {
        // Compiler data can retain a literal without any #no_reset globals.
        self.bridge.retained_storage.extend(targets.allocations);
        for (symbol, key) in targets.files {
            self.add_file_target(&symbol, &key)?;
        }
        for handle in targets.metadata {
            let source = handle
                .local_record()
                .ok_or(LowerError::InvalidInput(
                    "retained descriptor has no source record",
                ))?
                .source;
            self.bridge.bind_metadata(source, Some(&handle))?;
        }
        for source in targets.nominal_types {
            self.bridge.bind_metadata(source, None)?;
        }
        for provider in targets.foreign {
            let target = crate::foreign::retained(&mut self.bridge, &provider)?;
            retained_callables.record(provider.callable_identity(), target)?;
        }
        for certificate in targets.certificates {
            let original = certificate.body();
            let callable = original
                .callable_identity()
                .ok_or(LowerError::InvalidInput(
                    "retained callable has no source identity",
                ))?;
            let (selected, ty) = if let ExecutableBodyOrigin::GeneratedInitializer {
                source, ..
            } = original.origin
            {
                let target = self
                    .bridge
                    .inputs
                    .facts
                    .descriptor_publisher()
                    .and_then(|publisher| publisher.retained_initializer(&certificate))
                    .ok_or(LowerError::Unsupported {
                        operation: "retaining an initializer for a superseded or ambiguous type",
                        span: None,
                    })?;
                crate::synthetic::initializer_root(self, source, target)?
            } else {
                let ready = self.bridge.inputs.certified_procedure(&certificate)?;
                let facet = FacetKey::Body(ready.body.proc, ready.body.revision);
                let signature = ready.signature;
                let selected = self.select(facet)?;
                self.graph.add_root(selected.key.clone());
                let ty = self.bridge.ty(self
                    .bridge
                    .inputs
                    .pool
                    .intern_type(jai_intern::TypeView::Procedure(signature)))?;
                (selected, ty)
            };
            retained_callables.record(
                callable,
                (jai_jir::NativeFunctionTarget::Body(selected.key), ty),
            )?;
        }
        Ok(())
    }

    fn add_global(&mut self, global: &Global, symbol: &str) -> Result<u32> {
        if let Some(&index) = self.data_symbols.get(symbol) {
            if self.globals[index as usize].order != global.order {
                return Err(LowerError::InvalidInput(
                    "two globals use one native symbol",
                ));
            }
            return Ok(index);
        }
        let ty = self.bridge.ty(global.ty)?;
        // Select one source before lowering any defaults. Even translating
        // a discarded aggregate can select bodies, descriptors and backing.
        let value = if global.no_reset
            && let Some(value) = (self.baked)(symbol)?
        {
            data::GlobalValue::Retained(Box::new(value))
        } else {
            data::GlobalValue::Declared(self.initial_value(global, ty)?)
        };
        let index = u32::try_from(self.globals.len())
            .map_err(|_| LowerError::InvalidInput("too many globals"))?;
        if self.stage == ExecutableStage::Runtime {
            self.record_debug_global(global, ty, true);
        }
        self.data_symbols.insert(symbol.to_owned(), index);
        self.globals.push(data::PreparedGlobal {
            order: global.order,
            symbol: symbol.to_owned(),
            ty,
            value,
            alignment: global.alignment,
            no_reset: global.no_reset,
            storage: None,
        });
        Ok(index)
    }

    fn initial_value(
        &mut self,
        global: &Global,
        ty: jai_semantic_model::TypeId,
    ) -> Result<jai_semantic_model::ConstId> {
        Ok(match global.initializer {
            GlobalInitializer::Constant(id) => self.bridge.typed_constant(global.ty, id)?,
            GlobalInitializer::Callable(body) => {
                let selected = self.select(body)?;
                self.graph.add_root(selected.key.clone());
                let callable = selected
                    .key
                    .callable_identity()
                    .ok_or(LowerError::InvalidInput(
                        "data relocation does not name a callable body",
                    ))?;
                self.global_targets.push((
                    callable.clone(),
                    jai_jir::NativeFunctionTarget::Body(selected.key),
                ));
                self.bridge
                    .intern_constant(jai_semantic_model::ConstantValue::Procedure {
                        symbol: selected.name,
                        ty,
                        callable,
                    })
            },
            GlobalInitializer::External { .. } => {
                return Err(LowerError::InvalidInput(
                    "external global cannot enter data image",
                ));
            },
        })
    }

    fn record_debug_global(
        &mut self,
        global: &Global,
        ty: jai_semantic_model::TypeId,
        is_definition: bool,
    ) {
        if let Some((name, span)) = global
            .declaration
            .and_then(|def| self.bridge.inputs.facts.debug_global(def))
        {
            self.debug_globals.push(jai_jir::DebugGlobal {
                name: name.into(),
                ty,
                declared_at: jai_jir::DebugSourcePosition::source(span),
                symbol: global.symbol.clone(),
                is_definition,
            });
        }
    }

    pub(crate) fn stage(&self) -> ExecutableStage {
        self.stage
    }

    /// Roots and ordinary address-taking can introduce arbitrary arguments,
    /// even when the body was first selected by a direct call.
    pub(crate) fn select(&mut self, facet: FacetKey) -> Result<SelectedBody> {
        self.flow.escape(facet);
        self.select_body(facet, None)
    }

    pub(crate) fn direct(
        &mut self,
        facet: FacetKey,
        signature: jai_jir::SignatureId,
    ) -> Result<SelectedBody> {
        self.select_body(facet, Some(signature))
    }

    fn select_body(
        &mut self,
        facet: FacetKey,
        signature: Option<jai_jir::SignatureId>,
    ) -> Result<SelectedBody> {
        if let Some(selected) = self.selected.get(&facet) {
            return Ok(selected.clone());
        }
        let (selected, ready) = selection_info(&self.bridge, self.stage, facet)?;
        if self.stage == ExecutableStage::Runtime
            && let Some(signature) = signature
        {
            let mut params = self.bridge.any_parameters(signature);
            if let Some((slot, origin)) = params.next()
                && params.next().is_none()
                // The trace record publishes the procedure address. Its set
                // of callers is no longer bounded by direct calls in this graph.
                && self.bridge.trace_procedure(&ready, signature).is_none()
            {
                self.flow.direct(facet, slot, origin);
            }
        }
        self.selected.insert(facet, selected.clone());
        self.queue.push(facet);
        Ok(selected)
    }
}

pub(crate) fn selection_info<'a>(
    bridge: &Bridge<'a, '_>,
    stage: ExecutableStage,
    facet: FacetKey,
) -> Result<(SelectedBody, ReadyBody<'a>)> {
    let ready = ready_body(bridge.inputs, facet)?;
    let order = ready.order;
    let key = body_identity(&ready, bridge.universe(), stage).into();
    // Static procedure constants and direct calls must agree on one name.
    let name = match bridge.check_hooks.iter().find(|&&(_, body)| body == facet) {
        Some((hook, _)) => hook.symbol().to_owned(),
        None => format!("__jai_{}_{}_{}", order.file.0, order.start, order.instance),
    };
    Ok((
        SelectedBody {
            key,
            name,
            order: SelectedBodyOrder::Authored(order),
        },
        ready,
    ))
}

fn body_identity(
    ready: &ReadyBody<'_>,
    universe: jai_semantic_model::SemanticUniverseId,
    stage: ExecutableStage,
) -> ExecutableBodyIdentity {
    let order = ready.order;
    let mut fingerprint = ready.provider.declaration_fingerprint;
    // Body versions are distinct even for equal source providers.
    let revision = ready.body.revision.to_le_bytes();
    let instance = order.instance.to_le_bytes();
    for (byte, discriminator) in fingerprint
        .iter_mut()
        .zip(revision.into_iter().chain(instance))
    {
        *byte ^= discriminator;
    }
    ExecutableBodyIdentity {
        universe,
        stage,
        origin: ExecutableBodyOrigin::Declaration {
            provider: ready.provider,
            body_slot: order.instance,
            body_fingerprint: fingerprint,
        },
        specialization: None,
    }
}

impl LowerInputs<'_> {
    // The slot locates a candidate only. Authenticate the owner and complete
    // published identity in the certifying product before dropping its Arc.
    fn certified_procedure(
        &self,
        certificate: &jai_jir::CertifiedDataReference,
    ) -> Result<ReadyBody<'_>> {
        let original = certificate.body();
        if certificate.program().image().execution_owner() != self.execution_owner {
            return Err(LowerError::InvalidInput(
                "retained callable belongs to another workspace",
            ));
        }
        self.published_body(original)
    }

    pub(crate) fn published_body(&self, original: &ExecutableBodyKey) -> Result<ReadyBody<'_>> {
        let ExecutableBodyOrigin::Declaration { body_slot, .. } = original.origin else {
            return Err(LowerError::InvalidInput(
                "retained callable has no source body publication",
            ));
        };
        let facet = (body_slot != u32::MAX)
            .then(|| jai_check::ProcId::from_u32(body_slot))
            .and_then(|proc| self.facts.procedure_facet(proc))
            .ok_or(LowerError::InvalidInput(
                "retained callable has no published source body",
            ))?;
        let ready = ready_body(self, facet)?;
        if body_identity(&ready, original.universe, original.stage) != *original.identity() {
            return Err(LowerError::StaleDataCallback);
        }
        Ok(ready)
    }

    // Instruction coordinates may be absent without debug info. The body
    // start belongs to the active revision, even after a source edit.
    fn verification_site(&self, key: &ExecutableBodyKey) -> Option<jai_base::DiagnosticSourceSpan> {
        let ready = self.published_body(key).ok()?;
        let source = self.facts.debug_source(ready.body.fragment)?;
        // A 0..0 range denotes a file-wide error to the renderer. Mark
        // the first character even when the body starts at byte zero.
        let start = ready.order.start as usize;
        let bytes = ready.fragment.source().get(start..)?;
        let first = bytes[..bytes.len().min(4)].utf8_chunks().next()?;
        let width = first.valid().chars().next().map_or(1, char::len_utf8);
        jai_base::DiagnosticSourceSpan::new(
            source.clone(),
            jai_base::TextRange::new(start, start + width),
        )
        .ok()
    }

    /// Import a certified procedure into this workspace's constant pool.
    /// Neither a cast nor a matching byte representation can supply the ABI.
    pub fn retain_procedure(
        &self,
        certificate: &jai_jir::CertifiedDataReference,
        signature: jai_intern::ProcSigId,
    ) -> Result<jai_intern::ConstId> {
        let ready = self.certified_procedure(certificate)?;
        if ready.signature != signature {
            return Err(LowerError::InvalidInput(
                "returned procedure signature differs from its checked body",
            ));
        }
        Ok(self.pool.intern_const(jai_intern::ConstView::RetainedProc {
            proc: ready.body.proc,
            revision: ready.body.revision,
        }))
    }
}

pub(crate) fn ready_body<'a>(inputs: &'a LowerInputs<'_>, key: FacetKey) -> Result<ReadyBody<'a>> {
    let body = inputs
        .facts
        .body(key)
        .ok_or(LowerError::MissingReadyFacet(key))?;
    if key != FacetKey::Body(body.body.proc, body.body.revision)
        || body.order.file != body.fragment.file()
    {
        return Err(LowerError::InvalidInput(
            "body selection does not match the published body fact",
        ));
    }
    Ok(body)
}

struct Native<'a> {
    plan: &'a NativePlan,
    target: &'a FrozenTarget,
    compiler_data: Option<&'a jai_vm::CompilerDataCapture>,
    machine: Option<&'a jai_vm::machine::Machine>,
}

enum Mode<'a> {
    Native(Native<'a>),
    Ctfe(Ctfe<'a>),
}

// Infer the specialization from the request, never from a caller-supplied flag.
trait Request<'a, const NATIVE: bool> {
    type Bake: FnMut(&str) -> Result<Option<jai_vm::machine::MachineValue>>;
    fn mode(self) -> (Mode<'a>, Self::Bake);
}
impl<'a, F: FnMut(&str) -> Result<Option<jai_vm::machine::MachineValue>>> Request<'a, true>
    for (Native<'a>, F)
{
    type Bake = F;
    fn mode(self) -> (Mode<'a>, F) {
        (Mode::Native(self.0), self.1)
    }
}
impl<'a> Request<'a, false> for Ctfe<'a> {
    type Bake = fn(&str) -> Result<Option<jai_vm::machine::MachineValue>>;
    fn mode(self) -> (Mode<'a>, Self::Bake) {
        (Mode::Ctfe(self), |_| Ok(None))
    }
}

fn prepare<'a, const NATIVE: bool>(
    inputs: &LowerInputs<'_>,
    publisher: &mut crate::DescriptorPublisher,
    request: impl Request<'a, NATIVE>,
) -> Result<(CertifiedJirProgram, TypeRemap)> {
    publisher.prepare(inputs, |issuer| prepare_product(inputs, issuer, request))
}

fn prepare_product<'a, const NATIVE: bool>(
    inputs: &LowerInputs<'_>,
    issuer: &mut crate::bridge::DescriptorState,
    request: impl Request<'a, NATIVE>,
) -> Result<(CertifiedJirProgram, TypeRemap)> {
    let (mut mode, mut baked) = request.mode();
    let (entry, hooks, compiler_data, machine) = match &mode {
        Mode::Native(n) => (
            n.plan.entry,
            n.plan.check_hooks.as_slice(),
            n.compiler_data,
            n.machine,
        ),
        Mode::Ctfe(Ctfe::Call(entry, _)) => (Some(*entry), &[][..], None, None),
        Mode::Ctfe(Ctfe::TypeTable(..)) => (None, &[][..], None, None),
    };
    let stage = if NATIVE {
        ExecutableStage::Runtime
    } else {
        ExecutableStage::CompileTime
    };
    let mut work = Work {
        graph: ExecutableGraphBuilder::new(),
        bridge: Bridge::new(inputs, stage, issuer, machine, hooks)?,
        stage,
        selected: FxHashMap::default(),
        queue: Vec::new(),
        flow: Default::default(),
        baked: &mut baked,
        globals: Vec::new(),
        data_symbols: FxHashMap::default(),
        debug_globals: Vec::new(),
        debug_externals: FxHashSet::default(),
        generated: Vec::new(),
        trace_records: Vec::new(),
        global_targets: Vec::new(),
        source_lines: FxHashMap::default(),
        initializers: FxHashMap::default(),
        services: FxHashMap::default(),
        runtime_entry: None,
        context_info: None,
        observes_context_info: false,
        observed_extensions: FxHashSet::default(),
        pending_extensions: Vec::new(),
        reply_allocator: None,
    };
    let mut type_remap = TypeRemap::default();
    let root = match &mode {
        Mode::Ctfe(Ctfe::TypeTable(info, selection)) => {
            Some(crate::synthetic::type_table(&mut work, *info, *selection)?.key)
        },
        _ => entry
            .map(|facet| work.select(facet).map(|body| body.key))
            .transpose()?,
    };
    let root_kind = if let Some(entry) = root {
        work.graph.add_root(entry.clone());
        JirRootKind::Program { entry }
    } else {
        JirRootKind::Artifact
    };
    if let Mode::Ctfe(Ctfe::Call(_, CtfeInputs::Entries(entries))) = &mode {
        for &facet in *entries {
            let selected = work.select(facet)?;
            work.graph.add_root(selected.key.clone());
            type_remap.entries.insert(facet, selected.key);
        }
    }
    let mut exports = Vec::new();
    let mut check_hooks = Vec::new();
    if let Mode::Native(n) = &mode {
        let native = n.plan;
        for &(_, facet) in &native.check_hooks {
            let selected = work.select(facet)?;
            work.graph.add_root(selected.key.clone());
            check_hooks.push(selected.key);
        }
        if let Some(main) = native.runtime_main {
            work.runtime_entry = Some(crate::synthetic::entry(&mut work, main)?);
        }
        let mut requested_exports: Vec<_> = native.exports.iter().collect();
        requested_exports.sort_unstable_by_key(|export| &export.symbol);
        for export in requested_exports {
            let selected = work.select(export.body)?;
            work.graph.add_root(selected.key.clone());
            exports.push(NativeProcedureExport {
                body: selected.key,
                exported_symbol: export.symbol.clone(),
            });
        }
        let mut requested_globals: Vec<_> = native.globals.iter().collect();
        requested_globals.sort_unstable_by_key(|global| (global.order, global.symbol.as_str()));
        for global in requested_globals {
            if !matches!(global.initializer, GlobalInitializer::External { .. }) {
                work.add_global(global, &global.symbol)?;
            }
        }
    }
    let mut retained_callables = data::RetainedCallables::default();
    if let Some(capture) = compiler_data {
        for (symbol, key) in capture.file_targets() {
            work.add_file_target(symbol, key)?;
        }
        work.select_retained(capture.retained_targets()?, &mut retained_callables)?;
    }
    let guest = !NATIVE && entry.is_some();
    if guest {
        // The host can return a concrete message that no guest instruction
        // names. Treat the coordinator's admitted layouts as image roots.
        for &name in COMPILER_RECORD_NAMES {
            let role = crate::AbiType::Descriptor(name);
            if inputs.facts.abi_type(role).is_some() {
                work.bridge.abi_type(role)?;
            }
        }
    }
    let mut type_roots = Vec::new();
    match &mut mode {
        Mode::Ctfe(Ctfe::Call(
            _,
            CtfeInputs::Arguments {
                bindings: arguments,
                ids,
                ..
            },
        )) => {
            for &(ty, value) in *arguments {
                ids.push(work.bridge.typed_constant(ty, value)?);
            }
        },
        Mode::Ctfe(Ctfe::Call(_, CtfeInputs::Scalar)) | Mode::Native(_) => {},
        Mode::Ctfe(ctfe) => {
            let types = if let Ctfe::Call(_, CtfeInputs::Types(types)) = ctfe {
                *types
            } else {
                &[]
            };
            work.bridge
                .select_ctfe_types(types, &mut type_remap, &mut type_roots)?;
        },
    }
    let jobs = if NATIVE {
        usize::from(inputs.facts.jobs().get())
    } else {
        1
    };
    let mut pending_layout = Vec::new();
    let mut entries: Vec<(
        ExecutableBodyKey,
        jai_jir::FunctionBuilder,
        crate::synthetic::ContextInitializer,
    )> = Vec::new();
    let mut next = 0;
    let mut next_global = 0;
    let mut next_reflected = 0;
    let mut reflected_initializers = FxHashMap::default();
    let mut reflected_targets = Vec::new();
    loop {
        work.bridge.complete_nominals()?;
        if !NATIVE {
            work.bridge
                .select_ctfe_types(&[], &mut type_remap, &mut type_roots)?;
        }
        // Select storage after recording its referrer, so even cyclic
        // initializers terminate at the normal data-symbol deduplication.
        if !work.bridge.static_globals.is_empty() {
            while let Some(def) = work.bridge.static_globals.pop() {
                work.global(def)?;
            }
            continue;
        }
        for facet in work.bridge.take_reached_static_bodies() {
            let selected = work.select(facet)?;
            work.graph.add_root(selected.key);
        }
        // Let queued callers contribute their tags before rebuilding a
        // dispatcher. One pending replay absorbs all intervening widenings.
        let fresh = work.queue.get(next).copied();
        let Some(facet) = fresh.or_else(|| work.flow.retry()) else {
            // A final #no_reset edge can be the only runtime demand for a file
            // declaration. Its initializer may in turn select bodies or types.
            if NATIVE && next_global < work.globals.len() {
                let batch = &work.globals[next_global..];
                next_global += batch.len();
                let targets = work.bridge.retained_targets(batch)?;
                work.select_retained(targets, &mut retained_callables)?;
                // A retained procedure or descriptor may be reachable only via
                // this slot. Resume closure even without new file edges.
                continue;
            }
            let requests = work
                .bridge
                .reflected_initializers::<NATIVE>(&mut next_reflected)?;
            if requests.is_empty() {
                if NATIVE && work.bridge.select_literal_defaults()? {
                    continue;
                }
                // A whole-context observer, borrow or opaque contextual call
                // can inspect every extension. Otherwise select only the slots
                // actually used. Their defaults can introduce new callees and
                // new reads; close those edges before sealing the prologues.
                if !entries.is_empty() {
                    let count = work.bridge.inputs.facts.context_extensions().len();
                    if work.observes_context_info && work.observed_extensions.len() < count {
                        for index in 0..count {
                            work.observe_extension(index as u32);
                        }
                    }
                    if !work.pending_extensions.is_empty() {
                        let pending = std::mem::take(&mut work.pending_extensions);
                        for (_, builder, context) in &mut entries {
                            context.initialize_extensions(&mut work, builder, &pending)?;
                        }
                        continue;
                    }
                }
                let initialize = work.observes_context_info && !entries.is_empty();
                for (key, mut builder, context) in entries.drain(..) {
                    if initialize {
                        context.initialize_entry(&mut work, &mut builder)?;
                    }
                    pending_layout.push((key, builder));
                }
                if initialize {
                    continue;
                }
                break;
            }
            for (record, ty) in requests {
                let (value, target) = crate::synthetic::reflected_initializer(&mut work, ty)?;
                let jai_vm::Value::FunctionRef { callable, .. } = &value else {
                    unreachable!("a reflected initializer is a function reference");
                };
                reflected_targets.push((callable.as_ref().clone(), target));
                reflected_initializers.insert(record, value);
            }
            continue;
        };
        let selected = work.selected[&facet].clone();
        if fresh.is_some() {
            next += 1;
        } else {
            work.graph.discard_draft_edges(&selected.key);
        }
        let is_ctfe_entry =
            !NATIVE && (entry == Some(facet) || type_remap.entries.contains_key(&facet));
        let (function, context) = body::lower(
            &mut work,
            &selected.key,
            ready_body(inputs, facet)?,
            is_ctfe_entry,
        )?;
        let function = if NATIVE {
            let Some(function) = work.flow.finish(facet, function) else {
                continue;
            };
            function
        } else {
            function
        };
        if let Some(context) = context {
            entries.push((selected.key, function, context));
            continue;
        }
        pending_layout.push((selected.key, function));
        if jobs == 1 || pending_layout.len() >= (jobs * 8).min(128) {
            finish_layout(&mut work.graph, &mut pending_layout, jobs)?;
        }
    }
    let mut selected_types = Vec::new();
    if !NATIVE {
        work.bridge
            .select_ctfe_types(&[], &mut type_remap, &mut type_roots)?;
        work.bridge.map_descriptor_types(
            &mut type_remap,
            &work.initializers,
            &mut selected_types,
        )?;
    }
    for (facet, function) in work.flow.seal() {
        pending_layout.push((work.selected[&facet].key.clone(), function));
    }
    finish_layout(&mut work.graph, &mut pending_layout, jobs)?;
    let static_targets = work.bridge.take_static_targets();
    let providers = std::mem::take(&mut work.bridge.ctfe_foreign);
    let mut ordered: Vec<_> = work.selected.into_values().chain(work.generated).collect();
    ordered.sort_unstable_by_key(|selected| selected.order);
    if ordered
        .array_windows()
        .any(|[first, second]| first.order == second.order)
    {
        return Err(LowerError::InvalidInput(
            "two selected bodies share a source order key",
        ));
    }
    let mut globals = work.globals;
    globals.sort_unstable_by(|a, b| a.order.cmp(&b.order).then_with(|| a.symbol.cmp(&b.symbol)));
    let graph = work.graph.build().map_err(LowerError::Graph)?;
    let code_trees = std::mem::take(&mut work.bridge.code_trees);
    let mut literal_storage = std::mem::take(&mut work.bridge.literal_storage);
    if let Mode::Ctfe(Ctfe::Call(_, CtfeInputs::Arguments { strings, .. })) = &mut mode {
        strings.extend(literal_storage.iter().filter_map(|literal| {
            matches!(
                inputs.pool.const_view(literal.site),
                jai_intern::ConstView::CString(_)
            )
            .then_some(literal.site)
        }));
    }
    type_remap.frontier_sensitive =
        !globals.is_empty() || !literal_storage.is_empty() || work.bridge.observes_type_table;
    let compiler_views = std::mem::take(&mut work.bridge.compiler_views);
    let (stores, abi_layouts, mut reflection) = work.bridge.finish(&reflected_initializers)?;

    let encode = data::EncodeInputs {
        static_targets: &static_targets,
        stores: &stores,
        target: inputs.target,
        compiler_data,
        compiler_views: &compiler_views,
        retained_callables: &retained_callables,
    };
    let mut imports = Vec::new();
    let (encoded, global_data) = if NATIVE {
        reflection.records.extend(work.trace_records);
        reflected_targets.extend(work.global_targets);
        (
            data::encode(&encode, data::ImageInputs {
                globals: &globals,
                literals: literal_storage,
                imports: &[],
                reflection: &mut reflection,
                ctfe_type_infos: None,
                image_targets: &reflected_targets,
            })?,
            None,
        )
    } else {
        // Baked callback constants in a descriptor use the same selected
        // bodies as static constants in the separate mutable globals image.
        let shared = data::reflected_literals(&stores, &reflection, &mut literal_storage);
        imports.extend(shared.iter().map(|lit| (lit.site.to_u32(), lit.ty)));
        let reflection_data = data::encode(&encode, data::ImageInputs {
            globals: &[],
            literals: shared,
            imports: &[],
            reflection: &mut reflection,
            ctfe_type_infos: None,
            image_targets: &reflected_targets,
        })?;
        type_remap.global_bindings = globals
            .iter()
            .map(|global| (global.symbol.clone(), global.storage.clone()))
            .chain(
                work.trace_records
                    .iter()
                    .map(|record| (record.symbol.clone(), None)),
            )
            .collect();
        let globals = data::encode(&encode, data::ImageInputs {
            globals: &globals,
            literals: literal_storage,
            imports: &imports,
            reflection: &mut crate::type_info::Reflection {
                records: work.trace_records,
                ..Default::default()
            },
            ctfe_type_infos: Some(&reflection.infos),
            image_targets: &work.global_targets,
        })?;
        (reflection_data, globals)
    };
    let mut roots = metadata::roots(NATIVE, abi_layouts, &globals, encoded.as_ref());
    if let Mode::Ctfe(Ctfe::Call(_, CtfeInputs::Arguments { ids, .. })) = &mode {
        roots
            .merge(jai_jir::FrozenSemanticRoots::new(
                [],
                ids.iter().copied(),
                [],
                [],
            ))
            .map_err(|error| LowerError::TypeInfo(Box::new(error)))?;
    }
    if let Some((ty, value)) = work.reply_allocator {
        roots
            .merge(jai_jir::FrozenSemanticRoots::new([ty], [value], [], []))
            .map_err(|error| LowerError::TypeInfo(Box::new(error)))?;
    }
    if let Some(data) = &global_data
        && let Some(image) = &data.image
    {
        roots
            .merge(jai_jir::FrozenSemanticRoots::from_data_image(image))
            .map_err(|error| LowerError::TypeInfo(Box::new(error)))?;
        roots
            .merge(jai_jir::FrozenSemanticRoots::new(
                [],
                [],
                data.ctfe_type_infos.iter().map(|import| import.record()),
                [],
            ))
            .map_err(|error| LowerError::TypeInfo(Box::new(error)))?;
    }
    if !type_roots.is_empty() {
        roots
            .merge(jai_jir::FrozenSemanticRoots::new(
                type_roots.iter().map(|&(ty, _)| ty),
                [],
                type_roots
                    .iter()
                    .map(|&(_, record)| (inputs.execution_owner, record)),
                [],
            ))
            .map_err(|error| LowerError::TypeInfo(Box::new(error)))?;
    }
    let has_reflection = reflection.infos.iter().next().is_some();
    let image = FrozenSemanticImage::from_graph_with_roots(
        stores,
        inputs.target,
        inputs.execution_owner,
        has_reflection.then_some((inputs.execution_owner, reflection.infos)),
        code_trees,
        roots,
        &graph,
    )
    .map_err(|error| LowerError::Image(Box::new(error)))?;
    let image = if let Some((ty, value)) = work.reply_allocator {
        image
            .with_default_allocator(ty, value)
            .ok_or(LowerError::InvalidInput(
                "Compiler replies need a checked allocator aggregate",
            ))?
    } else {
        image
    };
    let identity = JirCertificationIdentity {
        universe: image.universe_id(),
        target: inputs.target,
        execution_owner: inputs.execution_owner,
    };
    let capabilities = if NATIVE {
        JirCapabilitySet::llvm_for(inputs.target.target())
    } else {
        JirCapabilitySet::compile_time_vm()
    };
    let emission = if let Mode::Native(Native { plan, target, .. }) = mode {
        let mut native = data::native_inputs(encoded, ordered, exports, target);
        if plan.entry.is_none() && target.physical() != jai_semantic_model::Target::Wasm64 {
            native = native.with_generated_storage(
                plan.globals
                    .iter()
                    .filter(|global| global.declaration.is_none())
                    .map(|global| global.symbol.clone()),
            );
        }
        Some(
            native
                .with_static_callables(static_targets)
                .map_err(LowerError::InvalidInput)?
                .with_check_hooks(check_hooks)
                .with_global_exports(plan.global_exports.clone())
                .with_debug_globals(work.debug_globals),
        )
    } else {
        type_remap.type_info_data = encoded.and_then(|data| data.image.map(Arc::new));
        type_remap.global_data = global_data
            .and_then(|data| Some((data.image?, data.ctfe_type_infos)))
            .map(|(image, imports)| {
                let preserved = globals
                    .iter()
                    .filter(|global| global.no_reset)
                    .map(|global| global.symbol.as_str())
                    .collect::<rustc_hash::FxHashSet<_>>();
                type_remap.no_reset_roots.extend(
                    image
                        .roots
                        .iter()
                        .filter(|root| preserved.contains(root.symbol.as_str()))
                        .cloned(),
                );
                (Arc::new(image), imports)
            });
        None
    };
    let jobs = inputs.facts.jobs();
    // A selected foreign address can live in private constant storage even
    // when the descriptor exports no arrays and there are no global roots.
    let descriptor_initializer = !imports.is_empty()
        || (!providers.is_empty()
            && type_remap.type_info_data.as_ref().is_some_and(|owner| {
                owner.relocations.iter().any(|site| {
                    site.callable
                        .as_ref()
                        .is_some_and(|id| providers.contains_key(id))
                })
            }));
    // Session preparation enters the loader through the global image, which
    // can be empty when all initializer sites belong to the descriptor.
    if descriptor_initializer && type_remap.global_data.is_none() {
        let empty = jai_semantic_model::DataImage {
            bytes: Vec::new(),
            roots: Vec::new(),
            allocations: Vec::new(),
            relocations: Vec::new(),
        };
        type_remap.global_data = Some((Arc::new(empty), Vec::new()));
    }
    let descriptors = descriptor_initializer.then(|| {
        let owner = type_remap
            .type_info_data
            .as_ref()
            .expect("descriptor owner");
        jai_jir::CtfeDescriptorImage {
            image: Arc::clone(owner),
            arrays: imports,
        }
    });
    let program = if let Some((data, _)) = &type_remap.global_data
        && (!providers.is_empty() || descriptors.is_some())
    {
        CertifiedJirProgram::seal_ctfe_with_globals(
            graph,
            image,
            root_kind,
            identity,
            jai_jir::CtfeGlobalImages {
                globals: Arc::clone(data),
                descriptors,
            },
            &providers,
            jobs,
        )
    } else {
        CertifiedJirProgram::seal_with_jobs(
            graph,
            image,
            root_kind,
            identity,
            capabilities,
            emission,
            jobs,
        )
    }
    .map_err(|errors| {
        let failures = errors
            .into_iter()
            .map(|error| {
                let site = error
                    .body
                    .as_deref()
                    .and_then(|key| inputs.verification_site(key));
                (error, site)
            })
            .collect();
        LowerError::Verification(crate::VerificationFailure(failures))
    })?;
    // A multi-entry cohort must not run a later entry's loader on behalf
    // of an earlier one, even when neither entry uses a mutable global.
    type_remap.frontier_sensitive |= program.ctfe_globals().is_some();
    // Only a sealed product can issue a retained reference. No reverse
    // bindings escape a failed selection, even when it reused old records.
    issuer.publish_types(selected_types);
    Ok((program, type_remap))
}

/// Stack-slot hoisting, instruction layout and signature pruning no longer
/// consult the bridge. Finalize these jobs off the shared discovery path and
/// publish in source selection order, regardless of worker completion order.
fn finish_layout(
    graph: &mut ExecutableGraphBuilder,
    builders: &mut Vec<(ExecutableBodyKey, jai_jir::FunctionBuilder)>,
    jobs: usize,
) -> Result<()> {
    let mut insert = |key, body| {
        graph
            .insert_function(key, body)
            .map_err(|err| LowerError::Graph(vec![err]))
    };
    let instructions: usize = builders.iter().map(|(_, b)| b.instruction_count()).sum();
    let width = jobs.min(builders.len()).min(instructions.div_ceil(1024));
    if width <= 1 || !jai_base::stack_floor_is_configured() {
        for (key, b) in builders.drain(..) {
            insert(key, b.finish_for_graph())?;
        }
        return Ok(());
    }
    let n = builders.len();
    // Transfer the remaining drain itself to the final group. Only the spawned
    // workers need owned chunks, and the caller keeps its builder capacity.
    enum Group<I, T> {
        Tail(I),
        Chunk(Vec<T>),
    }
    let mut remaining = Some(builders.drain(..));
    let mut result = Ok(());
    jai_base::compiler_ranges(
        n,
        std::num::NonZeroUsize::new(width).expect("parallel layout width"),
        |range| {
            if range.end == n {
                Group::Tail(remaining.take().expect("final layout group"))
            } else {
                Group::Chunk(
                    remaining
                        .as_mut()
                        .expect("remaining layout groups")
                        .by_ref()
                        .take(range.len())
                        .collect(),
                )
            }
        },
        |group| {
            let finish = |(key, b): (_, jai_jir::FunctionBuilder)| (key, b.finish_for_graph());
            match group {
                Group::Tail(drain) => drain.map(finish).collect::<Vec<_>>(),
                Group::Chunk(chunk) => chunk.into_iter().map(finish).collect(),
            }
        },
        |group| {
            if result.is_ok() {
                result = group
                    .into_iter()
                    .try_for_each(|(key, body)| insert(key, body));
            }
        },
    )
    .unwrap_or_else(|panic| std::panic::resume_unwind(panic.payload));
    result
}
