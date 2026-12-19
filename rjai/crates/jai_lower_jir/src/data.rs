//! Lower native data through the existing target encoder, retaining the exact
//! body identity beside each generated function relocation.

use jai_jir::{NativeDataSite, NativeEmissionInputs, NativeFunctionTarget, NativeProcedureExport};
use jai_semantic_model::{
    ConstId, DataImage, DataImageRelocationTarget, ExecutableCallableIdentity, FrozenTarget,
    OutputProjectionBuilder, SemanticStoresImage, TargetSpec, TypeId,
};
use rustc_hash::{FxHashMap, FxHashSet};

use crate::LowerError;
use crate::certify::SelectedBody;
use crate::type_info::Reflection;

pub(crate) struct LiteralStorage {
    pub(crate) site: jai_intern::ConstId,
    pub(crate) symbol: String,
    pub(crate) ty: TypeId,
    pub(crate) backing: LiteralBacking,
}

pub(crate) enum LiteralBacking {
    TerminatedBytes(Vec<u8>),
    Declared(ConstId),
    Placed(Box<jai_vm::machine::LiteralPlacement>),
}

/// Move only the reachable literal declarations into the descriptor image.
/// Its private backing (including string children) must be encoded exactly
/// once, even when a global Type initializer imports the same descriptor.
pub(crate) fn reflected_literals(
    stores: &SemanticStoresImage,
    reflection: &Reflection,
    literals: &mut Vec<LiteralStorage>,
) -> Vec<LiteralStorage> {
    if literals.is_empty() || reflection.constant_storage.is_empty() {
        return Vec::new();
    }
    let mut by_symbol: FxHashMap<_, _> = literals
        .iter()
        .map(|lit| (lit.symbol.as_str(), lit))
        .collect();
    let mut pending: Vec<_> = reflection
        .constant_storage
        .iter()
        .map(|row| row.2)
        .collect();
    let mut seen = FxHashSet::default();
    let mut selected = FxHashSet::default();
    while let Some(id) = pending.pop() {
        if !seen.insert(id) {
            continue;
        }
        let value = stores
            .constants()
            .get(id)
            .expect("selected reflection constant");
        if let jai_semantic_model::ConstantValue::DataPointer { target, .. } = value
            && let Some(literal) = by_symbol.remove(target.as_str())
        {
            if let LiteralBacking::Declared(child) = literal.backing {
                pending.push(child);
            }
            selected.insert(literal.site);
        }
        pending.extend(value.child_constants());
    }
    literals
        .extract_if(.., |literal| selected.contains(&literal.site))
        .collect()
}

pub(crate) fn literal_symbol(
    owner: jai_semantic_model::MetadataOwnerId,
    id: jai_intern::ConstId,
) -> String {
    jai_jir::ctfe_literal_symbol(owner, id.to_u32())
}

pub(crate) struct PreparedGlobal {
    pub(crate) order: crate::BodyOrder,
    pub(crate) symbol: String,
    pub(crate) ty: TypeId,
    pub(crate) alignment: Option<std::num::NonZeroU64>,
    pub(crate) no_reset: bool,
    pub(crate) value: GlobalValue,
    pub(crate) storage: Option<jai_jir::GlobalKey>,
}

pub(crate) enum GlobalValue {
    Declared(ConstId),
    Retained(Box<jai_vm::machine::MachineValue>),
}

impl PreparedGlobal {
    pub(crate) fn declared(&self) -> Option<ConstId> {
        match self.value {
            GlobalValue::Declared(id) => Some(id),
            GlobalValue::Retained(_) => None,
        }
    }
}

#[derive(Default)]
#[allow(
    clippy::disallowed_types,
    reason = "these maps are native emitter inputs in canonical symbol order"
)]
pub(crate) struct EncodedData {
    pub(crate) image: Option<DataImage>,
    pub(crate) globals:
        std::collections::BTreeMap<String, jai_semantic_model::NativeCompilerGlobal>,
    pub(crate) ctfe_type_infos: Vec<jai_vm::CtfeTypeInfoImport>,
    sections: std::collections::BTreeMap<String, jai_semantic_model::NativeSection>,
    relocations: Vec<(NativeDataSite, NativeFunctionTarget)>,
}

pub(crate) type CallableTarget = (ExecutableCallableIdentity, NativeFunctionTarget);

/// Original CTFE callable identity to its runtime target and signature. Keep
/// this distinct from native static sites: initializer IDs are product-local.
#[derive(Default)]
pub(crate) struct RetainedCallables(
    FxHashMap<ExecutableCallableIdentity, (NativeFunctionTarget, TypeId)>,
);

impl RetainedCallables {
    pub(crate) fn record(
        &mut self,
        identity: ExecutableCallableIdentity,
        binding: (NativeFunctionTarget, TypeId),
    ) -> Result<(), LowerError> {
        if self
            .0
            .get(&identity)
            .is_some_and(|previous| previous != &binding)
        {
            return Err(LowerError::InvalidInput(
                "conflicting targets for a retained callable",
            ));
        }
        self.0.insert(identity, binding);
        Ok(())
    }

    /// Check a retained Jai signature against the exact issuing body before
    /// replacing it. Comparing fingerprints between products cannot establish
    /// correspondence for private types. The native graph checks the new ABI.
    fn projection(
        &self,
        relocation: &jai_semantic_model::DataImageRelocation,
        certificates: &[jai_jir::CertifiedDataReference],
    ) -> Result<Option<&(NativeFunctionTarget, TypeId)>, LowerError> {
        let binding = relocation.callable.as_ref().and_then(|id| self.0.get(id));
        if certificates.is_empty() {
            // Foreign references have provider evidence instead of a Jai
            // certificate. An already typed site is a static native reference.
            return Ok(binding.filter(|(target, _)| {
                matches!(target, NativeFunctionTarget::External(_))
                    && relocation.callable_signature.is_none()
            }));
        }
        let Some(binding @ (NativeFunctionTarget::Body(_), _)) = binding else {
            return Err(LowerError::InvalidInput(
                "retained callable lacks a selected body",
            ));
        };
        for certificate in certificates {
            if certificate.body().callable_identity() != relocation.callable {
                return Err(LowerError::InvalidInput(
                    "retained callable differs from its certificate",
                ));
            }
            if let Some(original) = relocation.callable_signature {
                let program = certificate.program();
                let image = program.image();
                let signature = program
                    .graph()
                    .function(certificate.body())
                    .and_then(|body| body.signatures.get(&body.signature));
                if !signature
                    .is_some_and(|sig| image.matches_callable_signature(original, image, sig))
                {
                    return Err(LowerError::InvalidInput(
                        "retained callable signature differs from its original publication",
                    ));
                }
            }
        }
        Ok(Some(binding))
    }
}

/// Shared by the descriptor and mutable global images in CTFE.
pub(crate) struct EncodeInputs<'a> {
    pub(crate) static_targets: &'a [CallableTarget],
    pub(crate) stores: &'a SemanticStoresImage,
    pub(crate) target: TargetSpec,
    pub(crate) compiler_data: Option<&'a jai_vm::CompilerDataCapture>,
    pub(crate) compiler_views: &'a FxHashMap<String, u64>,
    pub(crate) retained_callables: &'a RetainedCallables,
}

pub(crate) struct ImageInputs<'a> {
    pub(crate) globals: &'a [PreparedGlobal],
    pub(crate) literals: Vec<LiteralStorage>,
    pub(crate) imports: &'a [(u32, TypeId)],
    pub(crate) reflection: &'a mut Reflection,
    pub(crate) ctfe_type_infos: Option<&'a jai_semantic_model::TypeInfoGraph>,
    pub(crate) image_targets: &'a [CallableTarget],
}

pub(crate) fn encode(
    &EncodeInputs {
        static_targets,
        stores,
        target,
        compiler_data,
        compiler_views,
        retained_callables,
    }: &EncodeInputs<'_>,
    ImageInputs {
        globals,
        literals,
        imports,
        reflection,
        ctfe_type_infos,
        image_targets,
    }: ImageInputs<'_>,
) -> Result<Option<EncodedData>, LowerError> {
    if compiler_data.is_none()
        && globals.is_empty()
        && literals.is_empty()
        && imports.is_empty()
        && reflection.records.is_empty()
        && reflection.constant_storage.is_empty()
    {
        return Ok(None);
    }
    let mut encoder = jai_vm::DataImageBuilder::new(stores.types(), stores.aggregates(), target);
    encoder.bind_metadata(std::mem::take(&mut reflection.retained));
    if let Some(infos) = ctfe_type_infos {
        encoder.import_ctfe_type_infos();
        for &(site, ty) in imports {
            let owner = infos
                .metadata_owner()
                .ok_or(LowerError::InvalidInput("missing descriptor owner"))?;
            encoder.import_ctfe_literal(&jai_jir::ctfe_literal_symbol(owner, site), ty)?;
        }
    }
    for (name, &extent) in compiler_views {
        encoder.bind_compiler_extent(name.clone(), extent);
    }
    let records = stores.records();
    // Resolve Type values in the same store that owns the descriptor roots
    // encoded below. The encoder also checks that the relocation target is
    // an actual Type_Info root in this image.
    let infos = ctfe_type_infos.unwrap_or(&reflection.infos);
    let context = infos
        .metadata_owner()
        .map(|execution_owner| jai_vm::ConstantExecutionContext {
            type_infos: infos,
            execution_owner,
            code_trees: None,
            code_graphs: None,
            code_cells: None,
            source_type_info_graph: None,
        });
    // Keep references into this selection: a static callback can be needed in
    // both CTFE images. Neither its symbol nor its signature identifies a body.
    let mut by_callable = FxHashMap::default();
    for (identity, target) in static_targets.iter().chain(image_targets) {
        if let Some(previous) = by_callable.insert(identity, target)
            && previous != target
        {
            return Err(LowerError::InvalidInput(
                "distinct data targets share a callable identity",
            ));
        }
    }
    for global in globals {
        match &global.value {
            GlobalValue::Retained(value) => {
                encoder.add_root(&global.symbol, global.ty, jai_vm::Value::Machine {
                    ty: global.ty,
                    value: value.as_ref().clone(),
                })?;
            },
            GlobalValue::Declared(id) => encoder.add_constant_root(
                &global.symbol,
                global.ty,
                *id,
                &records,
                context.as_ref(),
            )?,
        }
        if let Some(alignment) = global.alignment {
            encoder.request_root_alignment(&global.symbol, alignment.get())?;
        }
    }
    for literal in literals {
        match literal.backing {
            LiteralBacking::TerminatedBytes(bytes) => {
                encoder.add_root(literal.symbol, literal.ty, jai_vm::Value::RawBytes {
                    bytes,
                    relocations: Vec::new(),
                })?
            },
            LiteralBacking::Declared(id) => encoder.add_constant_root(
                literal.symbol,
                literal.ty,
                id,
                &records,
                context.as_ref(),
            )?,
            LiteralBacking::Placed(placement) => {
                encoder.add_placed_literal_root(literal.symbol, literal.ty, *placement)?
            },
        }
    }
    for root in reflection.records.drain(..) {
        encoder.add(root)?;
    }
    for (symbol, ty, constant, alignment) in reflection.constant_storage.drain(..) {
        encoder.add_constant_root(&symbol, ty, constant, &records, context.as_ref())?;
        encoder.request_root_alignment(&symbol, alignment)?;
    }
    let mut relocations = Vec::new();
    let mut bind =
        |site, relocation: &jai_semantic_model::DataImageRelocation| -> Result<(), LowerError> {
            if matches!(relocation.target, DataImageRelocationTarget::Function(_)) {
                let body = relocation
                    .callable
                    .as_ref()
                    .and_then(|identity| by_callable.get(identity).copied())
                    .ok_or(LowerError::InvalidInput(
                        "function relocation lacks an exact body target",
                    ))?;
                relocations.push((site, body.clone()));
            }
            Ok(())
        };
    let (image, globals, sections, ctfe_type_infos) = if compiler_data.is_some()
        || !retained_callables.0.is_empty()
    {
        let native = if let Some(capture) = compiler_data {
            encoder.bind_compiler_data(capture);
            encoder.build_native()?
        } else {
            // Ordinary #no_reset images need the original certificates too.
            encoder.build_ordinary_native()?
        };
        let mut projections = Vec::new();
        for ((site, relocation), certificates) in native.certified_relocations() {
            if let Some((target, ty)) = retained_callables.projection(relocation, certificates)? {
                projections.push((site.clone(), target, *ty));
            } else {
                bind(site.clone(), relocation)?;
            }
        }
        let (mut image, mut globals, _) = native.into_parts();
        for (site, target, ty) in projections {
            relocations.push((site.clone(), target.clone()));
            let relocation = match site {
                NativeDataSite::ImageRelocation { index } => {
                    &mut image.as_mut().expect("site has an image").relocations[index]
                },
                NativeDataSite::CompilerGlobalRelocation { symbol, index } => {
                    &mut globals
                        .get_mut(&symbol)
                        .expect("site has a global")
                        .relocations[index]
                },
            };
            if let NativeFunctionTarget::Body(key) = target {
                relocation.callable = key.callable_identity();
            }
            relocation.callable_signature = Some(ty);
        }
        (
            image,
            globals,
            compiler_data
                .map(|capture| capture.sections().clone())
                .unwrap_or_default(),
            Vec::new(),
        )
    } else {
        let (image, imports) = if ctfe_type_infos.is_some() {
            encoder.build_ctfe_globals()?
        } else {
            (encoder.build()?, Vec::new())
        };
        for (index, relocation) in image.relocations.iter().enumerate() {
            bind(NativeDataSite::ImageRelocation { index }, relocation)?;
        }
        (Some(image), Default::default(), Default::default(), imports)
    };
    Ok(Some(EncodedData {
        image,
        globals,
        ctfe_type_infos,
        sections,
        relocations,
    }))
}

pub(crate) fn native_inputs(
    data: Option<EncodedData>,
    ordered: Vec<SelectedBody>,
    exports: Vec<NativeProcedureExport>,
    target: &FrozenTarget,
) -> NativeEmissionInputs {
    let EncodedData {
        image,
        globals,
        sections,
        relocations,
        ..
    } = data.unwrap_or_default();
    let order = ordered.iter().map(|body| body.key.clone()).collect();
    NativeEmissionInputs::new(
        image,
        globals,
        ordered
            .into_iter()
            .map(|body| (body.key, body.name))
            .collect(),
        order,
        exports,
        relocations.into_iter().collect(),
        OutputProjectionBuilder::new(target).finish(),
    )
    .with_generated_declaration_names()
    // Places, direct data pointers and exports name roots. Only relocations
    // address the backing allocations created by the encoder.
    .with_image_symbols(jai_jir::NativeImageSymbols::Roots)
    .with_compiler_sections(sections)
}
