//! One-shot execution backing. Numeric handles never cross ownership domains
//! without translation. Pending nominal rows break structural pointer cycles.

use std::hash::BuildHasher;
use std::sync::Arc;

use hashbrown::HashTable;
use jai_base::TextRange;
use jai_check::FacetKey;
use jai_core::PodU32;
use jai_intern::{
    ConstId, ConstView, NominalId, NominalKind, NominalOrigin, ProcFlags, ProcSigId, StructLayout,
    TypeId, TypeView, Varargs,
};
use jai_jir::{FunctionBuilder, SignatureId};
use jai_semantic_model as backend;
use jai_semantic_model::TypeInfoRead;
use rustc_hash::{FxBuildHasher, FxHashMap, FxHashSet};

use crate::{AbiType, LowerError, LowerInputs};

type Result<T> = std::result::Result<T, LowerError>;

struct Remap<K: PodU32, V: Copy>(HashTable<(K, V)>);
impl<K: PodU32, V: Copy> Default for Remap<K, V> {
    fn default() -> Self {
        Self(HashTable::new())
    }
}
impl<K: PodU32, V: Copy> Remap<K, V> {
    fn get(&self, key: K) -> Option<V> {
        let key = key.to_u32();
        self.0
            .find(FxBuildHasher.hash_one(key), |&(k, _)| k.to_u32() == key)
            .map(|&(_, v)| v)
    }
    fn insert(&mut self, key: K, value: V) {
        self.0.insert_unique(
            FxBuildHasher.hash_one(key.to_u32()),
            (key, value),
            |&(k, _)| FxBuildHasher.hash_one(k.to_u32()),
        );
    }
}

/// A parked activation needs only its product's inverse Type mapping, not
/// entry keys, initial global storage or reflection data. Share it on yield.
#[derive(Clone, Default)]
pub struct ResultTypes(Option<Arc<SelectedTypes>>);

struct SelectedTypes {
    owner: backend::SemanticStoreOwnerId,
    ids: hashbrown::HashMap<backend::TypeId, TypeId, FxBuildHasher>,
}

impl ResultTypes {
    /// An independent builder may share the same universe and numeric IDs,
    /// but only the issuing store can supply a reference to a selected type.
    pub fn resolve(&self, value: backend::SemanticTypeReference) -> Option<TypeId> {
        let selected = self.0.as_ref()?;
        if value.owner() != selected.owner {
            return None;
        }
        selected.ids.get(&value.type_id()).copied()
    }
}

/// Exact Type denotations selected by one CTFE product.
#[derive(Default)]
pub struct TypeRemap {
    pub(crate) frontier_sensitive: bool,
    pub(crate) entries: rustc_hash::FxHashMap<jai_check::FacetKey, jai_jir::ExecutableBodyKey>,
    forward: hashbrown::HashMap<TypeId, backend::TypeId, FxBuildHasher>,
    reverse: ResultTypes,
    pub(crate) global_bindings: Vec<(String, Option<jai_jir::GlobalKey>)>,
    pub(crate) global_data: Option<(Arc<backend::DataImage>, Vec<jai_vm::CtfeTypeInfoImport>)>,
    pub(crate) no_reset_roots: Vec<backend::DataImageRoot>,
    pub(crate) type_info_data: Option<Arc<backend::DataImage>>,
}

impl TypeRemap {
    /// Multi-entry sharing cannot pre-place authored globals, initialize
    /// foreign addresses or freeze a later type table. Stack traces are immutable.
    pub fn frontier_sensitive(&self) -> bool {
        self.frontier_sensitive
    }
    /// Resolve only explicitly prepared alternative entry bodies.
    pub fn entry(&self, facet: jai_check::FacetKey) -> Option<&jai_jir::ExecutableBodyKey> {
        self.entries.get(&facet)
    }
    pub fn clean_to_backend(&self, ty: TypeId) -> Option<backend::TypeId> {
        self.forward.get(&ty).copied()
    }

    pub fn result_types(&self) -> &ResultTypes {
        &self.reverse
    }

    /// Certified descriptors, including any literal storage imported by globals.
    pub fn type_info_data(&self) -> Option<&Arc<backend::DataImage>> {
        self.type_info_data.as_ref()
    }

    /// Initial storage for CTFE globals. An empty image still requests
    /// initialization when only the selected descriptors have dependencies.
    pub fn global_data(&self) -> Option<(&backend::DataImage, &[jai_vm::CtfeTypeInfoImport])> {
        self.global_data
            .as_ref()
            .map(|(image, imports)| (image.as_ref(), imports.as_slice()))
    }

    /// Definitions with native counterparts and their source storage keys.
    /// Anonymous backing is retained through the descriptor by `#no_reset`,
    /// not bound to a native global merely because the VM needs a symbol.
    pub fn global_bindings(&self) -> impl Iterator<Item = (&str, Option<&jai_jir::GlobalKey>)> {
        self.global_bindings
            .iter()
            .map(|(symbol, key)| (symbol.as_str(), key.as_ref()))
    }

    /// Roots whose storage must stay available for native output.
    pub fn no_reset_roots(&self) -> &[backend::DataImageRoot] {
        &self.no_reset_roots
    }

    fn insert(
        &mut self,
        owner: backend::SemanticStoreOwnerId,
        clean: TypeId,
        lowered: backend::TypeId,
    ) -> Result<()> {
        let selected = self.reverse.0.get_or_insert_with(|| {
            Arc::new(SelectedTypes {
                owner,
                ids: Default::default(),
            })
        });
        let selected = Arc::get_mut(selected).expect("unpublished Type map");
        match selected.ids.entry(lowered) {
            hashbrown::hash_map::Entry::Vacant(slot) => {
                slot.insert(clean);
                self.forward.insert(clean, lowered);
                Ok(())
            },
            hashbrown::hash_map::Entry::Occupied(slot) if *slot.get() == clean => Ok(()),
            hashbrown::hash_map::Entry::Occupied(_) => Err(LowerError::InvalidInput(
                "different clean Type values share one backend Type identity",
            )),
        }
    }
}

/// Checked initializer paths projected onto each implicit record seed. A
/// leaf replaces a complete field; a branch still needs its other fields.
/// Array indices can be sparse, so never size a bitset by a path component.
#[derive(Default)]
pub(crate) struct FieldWrites(FxHashMap<usize, FieldWrites>);

impl FieldWrites {
    pub(crate) fn insert(&mut self, path: &[u32]) {
        let mut node = self;
        for &index in path {
            node = node.0.entry(index as usize).or_default();
        }
    }

    pub(crate) fn subtree(&self, path: &[u32]) -> &Self {
        path.iter().fold(self, |node, &i| &node.0[&(i as usize)])
    }

    pub(crate) fn child(&self, index: usize) -> Option<&Self> {
        self.0.get(&index)
    }
}

pub(crate) fn descriptor_step(ordinal: u32) -> Option<jai_check::PlaceStep> {
    use jai_check::PlaceStep;
    Some(match ordinal {
        0 => PlaceStep::Count,
        1 => PlaceStep::Data,
        2 => PlaceStep::Capacity,
        3 => PlaceStep::Allocator,
        _ => return None,
    })
}

pub(crate) enum ConstantOperand {
    Stored(backend::ConstId),
    Initializer(TypeId),
}

#[derive(Clone, Copy)]
struct TypedPack {
    index: usize,
    element: backend::TypeId,
}

#[derive(Clone, Copy)]
struct MappedSignature {
    id: SignatureId,
    variadic: Option<TypedPack>,
}

/// One product's executable ABIs. Distinct source signatures can lower to
/// the same ABI (e.g. after erasure); typed pack metadata stays source-local.
#[derive(Default)]
struct Signatures {
    source: Remap<ProcSigId, MappedSignature>,
    ids: HashTable<SignatureId>,
    definitions: Vec<backend::ExecutableSignature>,
}

impl Signatures {
    fn intern(&mut self, definition: backend::ExecutableSignature) -> Result<SignatureId> {
        let hash = FxBuildHasher.hash_one(&definition);
        if let Some(&id) = self.ids.find(hash, |&id| self.get(id) == &definition) {
            return Ok(id);
        }
        let index = u32::try_from(self.definitions.len())
            .map_err(|_| LowerError::InvalidInput("too many executable signatures"))?;
        let id = SignatureId(index);
        self.definitions.push(definition);
        self.ids.insert_unique(hash, id, |id| {
            FxBuildHasher.hash_one(&self.definitions[id.0 as usize])
        });
        Ok(id)
    }

    fn get(&self, id: SignatureId) -> &backend::ExecutableSignature {
        &self.definitions[id.0 as usize]
    }
}

/// Structural template formals have no executable slot, even in a concrete
/// declaration or a completed explicit bake. Return source body positions
/// alongside the types so body entry and signature construction agree. The
/// single pack position carries its element type; C ellipsis has no position.
pub(crate) fn executable_formals(
    pool: &jai_intern::InternPool,
    signature: ProcSigId,
) -> impl Iterator<Item = (usize, TypeId)> {
    let sig = pool.proc_sig(signature);
    let pack = sig.pack_index();
    let mut fixed = sig.params.iter().copied();
    (0..sig.params.len() + usize::from(pack.is_some())).filter_map(move |index| {
        if pack == Some(index) {
            return Some((index, sig.varargs.element()?));
        }
        let ty = fixed.next()?;
        (!pool.is_procedure_template(ty)).then_some((index, ty))
    })
}

struct SignatureShape {
    parameters: Vec<backend::TypeId>,
    returns: Vec<backend::TypeId>,
    variadic: Option<TypedPack>,
}

mod associated;
mod publication;
mod templates;
pub use publication::DescriptorPublisher;
pub(crate) use publication::DescriptorState;

#[derive(Default)]
struct DescriptorSelection {
    seen: FxHashSet<backend::TypeInfoId>,
    records: Vec<backend::TypeInfoId>,
}

struct ProjectionLayout {
    source: Arc<backend::AggregateSourceId>,
    fields: Box<[(u64, backend::LayoutFieldRole)]>,
}

pub(crate) struct Bridge<'a, 'i> {
    abi_names: Option<FxHashMap<TypeId, &'static str>>,
    pub(crate) inputs: &'a LowerInputs<'i>,
    pub(crate) check_hooks: &'a [(backend::CheckHook, FacetKey)],
    pub(crate) observes_type_table: bool,
    pub(crate) literal_storage: Vec<crate::data::LiteralStorage>,
    working: Option<&'a jai_vm::machine::Machine>,
    pending_literals: Vec<(usize, ConstId)>,
    pub(crate) retained_storage: FxHashSet<backend::AllocationIdentity>,
    pub(crate) compiler_views: FxHashMap<String, u64>,
    issuer: &'a mut DescriptorState,
    pub(crate) code_trees: Vec<jai_codetree::PublishedCodeTree>,
    signatures: Signatures,
    types: Remap<TypeId, backend::TypeId>,
    constants: Remap<ConstId, backend::ConstId>,
    defaults: Remap<TypeId, backend::ConstId>,
    explicit_defaults: Remap<TypeId, bool>,
    nominals: Remap<NominalId, backend::AggregateId>,
    pending: Vec<(NominalId, backend::AggregateId, backend::AggregateSourceId)>,
    abi_layouts: Vec<backend::TypeId>,
    next_nominal: usize,
    reflected_aggregates: FxHashMap<backend::TypeId, TypeId>,
    template_inputs: templates::Inputs,
    /// Storage-only members. Only structs can be flattened in reflection.
    pub(crate) embedded_members:
        FxHashMap<backend::AggregateMemberId, jai_check::EmbeddedReflection>,
    retained_descriptors: rustc_hash::FxHashMap<jai_vm::RetainedMetadata, backend::TypeInfoId>,
    retained_paths: Option<Box<publication::DescriptorPaths>>,
    reflection_abi_prepared: bool,
    selection: Option<Box<DescriptorSelection>>,
    reflected: Remap<TypeId, backend::TypeInfoId>,
    type_values: Vec<TypeId>,
    pub(crate) recovers_descriptor_types: bool,
    stage: jai_jir::ExecutableStage,
    layouts: backend::LayoutStore,
    projections: Remap<NominalId, u32>,
    roles: Vec<ProjectionLayout>,
    pub(crate) ctfe_foreign:
        FxHashMap<backend::ExecutableCallableIdentity, Arc<backend::SelectedForeignProvider>>,
    static_bodies: Vec<FacetKey>,
    pub(crate) static_globals: Vec<jai_check::DefId>,
    static_targets: Vec<(
        backend::ExecutableCallableIdentity,
        jai_jir::NativeFunctionTarget,
    )>,
}

impl<'a, 'i> Bridge<'a, 'i> {
    pub(crate) fn new(
        inputs: &'a LowerInputs<'i>,
        stage: jai_jir::ExecutableStage,
        issuer: &'a mut DescriptorState,
        working: Option<&'a jai_vm::machine::Machine>,
        check_hooks: &'a [(backend::CheckHook, FacetKey)],
    ) -> Result<Self> {
        let expected = crate::target_layout(inputs.target.target());
        if expected != inputs.pool.target()
            || inputs.target.pointer_size() != expected.pointer_size
            || inputs.target.pointer_align() != expected.pointer_align
            || inputs.target.int_size() != expected.int_size
        {
            return Err(LowerError::InvalidInput(
                "selection and backend disagree on the executable target",
            ));
        }
        Ok(Self {
            inputs,
            abi_names: None,
            check_hooks,
            observes_type_table: false,
            literal_storage: Vec::new(),
            working,
            pending_literals: Vec::new(),
            retained_storage: FxHashSet::default(),
            compiler_views: Default::default(),
            code_trees: Vec::new(),
            issuer,
            signatures: Signatures::default(),
            types: Remap::default(),
            constants: Remap::default(),
            defaults: Remap::default(),
            explicit_defaults: Remap::default(),
            nominals: Remap::default(),
            pending: Vec::new(),
            abi_layouts: Vec::new(),
            next_nominal: 0,
            reflected_aggregates: FxHashMap::default(),
            template_inputs: Default::default(),
            embedded_members: FxHashMap::default(),
            retained_descriptors: Default::default(),
            retained_paths: None,
            reflection_abi_prepared: false,
            selection: (stage == jai_jir::ExecutableStage::CompileTime).then(Box::default),
            reflected: Remap::default(),
            type_values: Vec::new(),
            recovers_descriptor_types: false,
            stage,
            layouts: backend::LayoutStore::new(),
            projections: Remap::default(),
            roles: Vec::new(),
            ctfe_foreign: Default::default(),
            static_bodies: Vec::new(),
            static_globals: Vec::new(),
            static_targets: Vec::new(),
        })
    }

    pub(crate) fn universe(&self) -> backend::SemanticUniverseId {
        self.issuer.stores.universe_id()
    }

    pub(crate) fn c_variadic_type(&mut self, ty: backend::TypeId) -> Result<backend::TypeId> {
        // The ABI policy resolves nominal representations and finds the widened
        // primitives in the same store as the call operands.
        self.complete_nominals()?;
        self.ty(TypeId::S32)?;
        self.ty(TypeId::F64)?;
        jai_abi::c_default_promotion_from_records(&self.issuer.stores.records(), ty)
            .map(jai_abi::CDefaultPromotion::promoted_type)
            .map_err(|error| LowerError::Abi(Box::new(error)))
    }

    pub(crate) fn runtime_service(
        &mut self,
        source: &backend::CompilerRuntimeSource,
        foreign: &crate::ForeignProcedure,
        service: backend::CompileTimeRuntimeService,
    ) -> Result<backend::RuntimeServiceWitness> {
        let signature = self.signature(foreign.signature)?;
        self.complete_nominals()?;
        source
            .issue_checked_service(
                &self.issuer.stores,
                foreign.provider,
                &self.inputs.target,
                signature,
                service,
            )
            .map_err(|error| LowerError::RuntimeService(foreign.symbol.clone(), error))
    }

    pub(crate) fn ty(&mut self, id: TypeId) -> Result<backend::TypeId> {
        if let Some(raw) = self.types.get(id) {
            return Ok(raw);
        }
        use TypeView as C;
        use backend::PrimitiveType as P;
        let pool = self.inputs.pool;
        let record = match pool
            .try_type_view(id)
            .ok_or(LowerError::InvalidInput("unpublished clean type"))?
        {
            C::Void => backend::Type::Primitive(P::Void),
            C::Bool => backend::Type::Primitive(P::Bool),
            C::Int { bits, signed } => backend::Type::Primitive(match (bits, signed) {
                (8, false) => P::U8,
                (16, false) => P::U16,
                (32, false) => P::U32,
                (64, false) => P::U64,
                (128, false) => P::U128,
                (8, true) => P::S8,
                (16, true) => P::S16,
                (32, true) => P::S32,
                (64, true) => P::S64,
                (128, true) => P::S128,
                _ => return Err(unsupported("integer width")),
            }),
            C::Float { bits: 32 } => backend::Type::Primitive(P::F32),
            C::Float { bits: 64 } => backend::Type::Primitive(P::F64),
            C::String => backend::Type::Primitive(P::String),
            C::Type => backend::Type::Primitive(P::Type),
            C::Any => {
                self.abi_type(AbiType::AnyStruct)?;
                backend::Type::Primitive(P::Any)
            },
            C::Code => backend::Type::Primitive(P::Code),
            C::CodeNode => backend::Type::Primitive(P::CodeNode),
            C::Null => backend::Type::Null,
            C::UntypedInt => backend::Type::UntypedInteger,
            C::UntypedFloat => backend::Type::UntypedFloat,
            C::Pointer { pointee } => backend::Type::Pointer {
                pointee: self.ty(pointee)?,
                typed: pointee != TypeId::VOID,
            },
            C::FixedArray { elem, len } => backend::Type::FixedArray {
                element: self.ty(elem)?,
                length: len,
            },
            C::Slice { elem } => backend::Type::ArrayView {
                element: self.ty(elem)?,
            },
            C::DynArray { elem } => backend::Type::ResizableArray {
                element: self.ty(elem)?,
            },
            C::Procedure(signature) => {
                // Describing a procedure requires its context flag, not the
                // executable Context layout or its runtime initializers.
                let sig = pool.proc_sig(signature);
                let shape = self.signature_shape(signature)?;
                let mut parameters: Vec<_> = shape.parameters.into_iter().map(parameter).collect();
                // A source pack names its element, not the executable array view.
                // C ellipsis has no runtime parameter at all.
                let variadic_parameter = if sig.varargs == Varargs::C {
                    let index = parameters.len();
                    parameters.push(parameter(self.ty(TypeId::VOID)?));
                    Some(index)
                } else {
                    shape.variadic.map(|pack| {
                        parameters[pack.index].ty = pack.element;
                        pack.index
                    })
                };
                reflected_procedure(sig, parameters, shape.returns, variadic_parameter)
            },
            C::Nominal(nominal) => backend::Type::Aggregate {
                definition: self.reserve(nominal)?,
                arguments: Vec::new(),
            },
            C::Variant {
                nominal,
                underlying,
                flags,
            } => backend::Type::Distinct {
                name: pool.nominal(nominal).name.as_str().into(),
                nominal_identity: self.issuer.variant(nominal),
                underlying: self.ty(underlying)?,
                variant_flags: (if flags.contains(jai_intern::VariantFlags::DISTINCT) {
                    backend::Type::DISTINCT_VARIANT
                } else {
                    0
                }) | (if flags.contains(jai_intern::VariantFlags::ISA) {
                    backend::Type::ISA_VARIANT
                } else {
                    0
                }),
            },
            C::Error
            | C::PolymorphicVar(_)
            | C::ValueParameter { .. }
            | C::TypePack(_)
            | C::TemplateBinder { .. }
            | C::TemplateMember { .. }
            | C::MemberType { .. }
            | C::PolyFixedArray { .. }
            | C::PolyApplication { .. } => {
                return Err(LowerError::InvalidInput(
                    "non-concrete type in executable selection",
                ));
            },
            _ => return Err(unsupported("type without a JIR representation")),
        };
        let legacy = self.issuer.stores.types.intern(record);
        self.types.insert(id, legacy);
        Ok(legacy)
    }

    pub(crate) fn context_base(&self) -> Result<TypeId> {
        let facts = self.inputs.facts;
        if let Some(base) = facts.abi_type(AbiType::ContextBase) {
            return Ok(base);
        }
        // A context-free #run can select a traced procedure without calling it.
        // Checking the Context wrapper publishes its embedded base.
        if let Some(ty) = facts.abi_type(AbiType::Context)
            && let TypeView::Nominal(wrapper) = self.inputs.pool.type_view(ty)
            && facts.aggregate(wrapper).is_none()
        {
            let key = FacetKey::AggregateShape(wrapper);
            return Err(LowerError::MissingReadyFacet(key));
        }
        Err(LowerError::MissingAbiType(AbiType::ContextBase))
    }

    pub(crate) fn abi_type(&mut self, role: AbiType) -> Result<TypeId> {
        let id = self
            .inputs
            .facts
            .abi_type(role)
            .ok_or(LowerError::MissingAbiType(role))?;
        self.register_abi_type(id)
    }

    fn register_abi_type(&mut self, id: TypeId) -> Result<TypeId> {
        if !matches!(self.inputs.pool.type_view(id), TypeView::Nominal(_)) {
            return Err(LowerError::InvalidInput(
                "canonical executable ABI type is not an aggregate",
            ));
        }
        let ty = self.ty(id)?;
        if !self.abi_layouts.contains(&ty) {
            self.abi_layouts.push(ty);
        }
        Ok(id)
    }

    pub(crate) fn pointer(&mut self, target: TypeId) -> Result<backend::TypeId> {
        let pointee = self.ty(target)?;
        Ok(self.issuer.stores.types.intern(backend::Type::Pointer {
            pointee,
            typed: target != TypeId::VOID,
        }))
    }

    pub(crate) fn signature(&mut self, id: ProcSigId) -> Result<backend::ExecutableSignature> {
        let key = self.signature_id(id)?;
        Ok(self.signatures.get(key).clone())
    }

    pub(crate) fn definition(&self, id: SignatureId) -> &backend::ExecutableSignature {
        self.signatures.get(id)
    }

    pub(crate) fn function(&self, id: SignatureId) -> FunctionBuilder {
        FunctionBuilder::new(id, self.definition(id).clone())
    }

    pub(crate) fn register_signature(&self, builder: &mut FunctionBuilder, id: SignatureId) {
        if builder.signature_definition(id).is_none() {
            builder.register_signature(id, self.definition(id).clone());
        }
    }

    pub(crate) fn generated_body(
        &mut self,
        definition: backend::ExecutableSignature,
    ) -> Result<FunctionBuilder> {
        let id = self.signatures.intern(definition)?;
        Ok(self.function(id))
    }

    pub(crate) fn signature_id(&mut self, id: ProcSigId) -> Result<SignatureId> {
        if let Some(mapped) = self.signatures.source.get(id) {
            return Ok(mapped.id);
        }
        let sig = self.inputs.pool.proc_sig(id);
        let context_type = if sig.has_context() {
            let context = self.abi_type(AbiType::Context)?;
            Some(self.pointer(context)?)
        } else {
            None
        };
        let shape = self.signature_shape(id)?;
        let definition = backend::ExecutableSignature {
            parameters: shape.parameters,
            returns: shape.returns,
            context_type,
            calling_convention: if sig.flags.contains(ProcFlags::C_CALL) {
                backend::ExecutableCallingConvention::C
            } else {
                backend::ExecutableCallingConvention::Jai
            },
            variadic: sig.varargs == Varargs::C,
            compile_time_only: false,
        };
        let key = self.signatures.intern(definition)?;
        self.signatures.source.insert(id, MappedSignature {
            id: key,
            variadic: shape.variadic,
        });
        Ok(key)
    }

    fn signature_shape(&mut self, id: ProcSigId) -> Result<SignatureShape> {
        if let Some(mapped) = self.signatures.source.get(id) {
            let definition = self.signatures.get(mapped.id);
            return Ok(SignatureShape {
                parameters: definition.parameters.clone(),
                returns: definition.returns.clone(),
                variadic: mapped.variadic,
            });
        }
        let pool = self.inputs.pool;
        let sig = pool.proc_sig(id);
        let pack = sig.pack_index();
        if pack.is_some_and(|index| index > sig.params.len()) {
            return Err(LowerError::InvalidInput(
                "variadic parameter is outside its signature",
            ));
        }
        let mut parameters = Vec::with_capacity(sig.params.len() + usize::from(pack.is_some()));
        let mut typed_pack = None;
        for (position, ty) in executable_formals(pool, id) {
            let element = self.ty(ty)?;
            if pack == Some(position) {
                typed_pack = Some(TypedPack {
                    index: parameters.len(),
                    element,
                });
                parameters.push(
                    self.issuer
                        .stores
                        .types
                        .intern(backend::Type::ArrayView { element }),
                );
            } else {
                parameters.push(element);
            }
        }
        let returns = sig
            .returns
            .iter()
            .map(|&ty| self.ty(ty))
            .collect::<Result<Vec<_>>>()?;
        Ok(SignatureShape {
            parameters,
            returns,
            variadic: typed_pack,
        })
    }

    pub(crate) fn field_projection(
        &mut self,
        ty: TypeId,
        index: u32,
    ) -> Result<(jai_jir::MemberProjection, TypeId)> {
        let TypeView::Nominal(nominal) = self.inputs.pool.type_view(ty) else {
            return Err(LowerError::InvalidInput(
                "field selection base has no nominal aggregate",
            ));
        };
        let shape = self
            .inputs
            .facts
            .aggregate(nominal)
            .ok_or(LowerError::MissingReadyFacet(FacetKey::AggregateShape(
                nominal,
            )))?;
        let (field_ty, offset, name) = if let Some(field) = shape.fields.get(index as usize) {
            (field.ty, field.offset, field.name)
        } else if self.inputs.facts.abi_type(AbiType::Context) == Some(ty)
            && let Some(field) = self
                .inputs
                .facts
                .context_extensions()
                .get(index as usize - shape.fields.len())
        {
            (field.ty, field.offset, field.name)
        } else {
            return Err(LowerError::InvalidInput(
                "checked field index exceeds aggregate shape",
            ));
        };
        let legacy_ty = self.ty(field_ty)?;
        let tag = shape.tagged && index == 0;
        let layout = self.projection_layout(nominal)?;
        let (size, role) = layout
            .fields
            .get(index as usize)
            .ok_or(LowerError::LayoutDisagreement(nominal))?;
        let member = (!tag).then(|| jai_jir::ProjectedMemberId {
            source: layout.source.clone(),
            range: layout.source.range,
            ordinal: index,
        });
        let projection = jai_jir::MemberProjection::new(name.as_str(), legacy_ty, offset)
            .layout(*size, role.clone())
            .member(member);
        Ok((projection, field_ty))
    }

    pub(crate) fn named_field(&self, ty: TypeId, name: &str) -> Result<Option<u32>> {
        let TypeView::Nominal(nominal) = self.inputs.pool.type_view(ty) else {
            return Err(LowerError::InvalidInput("expected a Preload record"));
        };
        let shape = self
            .inputs
            .facts
            .aggregate(nominal)
            .ok_or(LowerError::MissingReadyFacet(FacetKey::AggregateShape(
                nominal,
            )))?;
        Ok(shape
            .fields
            .iter()
            .position(|field| field.name.as_str() == name)
            .map(|i| i as u32))
    }

    fn projection_layout(&mut self, nominal: NominalId) -> Result<&ProjectionLayout> {
        let slot = if let Some(slot) = self.projections.get(nominal) {
            slot
        } else {
            let aggregate = self.reserve(nominal)?;
            let source = self
                .issuer
                .stores
                .aggregates
                .get(aggregate)
                .and_then(|record| record.source)
                .ok_or(LowerError::InvalidInput(
                    "reserved aggregate has no provenance",
                ))?;
            let shape =
                self.inputs
                    .facts
                    .aggregate(nominal)
                    .ok_or(LowerError::MissingReadyFacet(FacetKey::AggregateShape(
                        nominal,
                    )))?;
            let extras = if self.inputs.facts.abi_type(AbiType::Context) == Some(shape.ty) {
                self.inputs.facts.context_extensions()
            } else {
                &[]
            };
            let ty = self.ty(shape.ty)?;
            self.complete_nominals()?;
            let layout = self
                .layouts
                .layout_of(
                    &self.issuer.stores.types,
                    &self.issuer.stores.aggregates,
                    ty,
                    &self.inputs.target,
                )
                .map_err(|error| LowerError::BackendLayout(Box::new(error)))?;
            let layout = self
                .layouts
                .get(layout)
                .expect("backend projected aggregate layout");
            let mut roles = vec![None; shape.fields.len() + extras.len()];
            for field in &layout.fields {
                let ordinal = match field.origin {
                    backend::LayoutFieldOrigin::Member(member) => member.ordinal as usize,
                    backend::LayoutFieldOrigin::UnionTag(_) if shape.tagged => 0,
                    _ => continue,
                };
                let offset = shape
                    .fields
                    .get(ordinal)
                    .map(|field| field.offset)
                    .or_else(|| {
                        ordinal
                            .checked_sub(shape.fields.len())
                            .and_then(|index| extras.get(index))
                            .map(|field| field.offset)
                    });
                if offset != Some(field.offset) {
                    return Err(LowerError::LayoutDisagreement(nominal));
                }
                let size = self
                    .layouts
                    .get(field.layout)
                    .expect("backend projected field layout")
                    .size;
                roles[ordinal] = Some((size, field.role.clone()));
            }
            let roles = roles
                .into_iter()
                .collect::<Option<Box<[_]>>>()
                .ok_or(LowerError::LayoutDisagreement(nominal))?;
            let slot = u32::try_from(self.roles.len())
                .map_err(|_| LowerError::InvalidInput("too many aggregate layouts"))?;
            self.roles.push(ProjectionLayout {
                source: Arc::new(source),
                fields: roles,
            });
            self.projections.insert(nominal, slot);
            slot
        };
        Ok(&self.roles[slot as usize])
    }

    fn compiler_field_enum_name(&self, ty: TypeId) -> Option<String> {
        // The authenticated record's exact field type issues this identity.
        // Neither the enum's own spelling nor a user record's name grants it.
        let facts = self.inputs.facts;
        [("Message", "kind"), ("Message_Import", "module_type")]
            .into_iter()
            .find_map(|(owner, field)| {
                let owner_ty = facts.abi_type(AbiType::Descriptor(owner))?;
                let TypeView::Nominal(nominal) = self.inputs.pool.type_view(owner_ty) else {
                    return None;
                };
                facts
                    .aggregate(nominal)?
                    .fields
                    .iter()
                    .any(|row| row.ty == ty && row.name.as_str() == field)
                    .then(|| {
                        backend::admitted_nested_aggregate_name(
                            owner,
                            Some(field),
                            backend::AggregateKind::Enum,
                            0,
                        )
                    })
            })
    }

    fn reserve(&mut self, nominal: NominalId) -> Result<backend::AggregateId> {
        if let Some(raw) = self.nominals.get(nominal) {
            return Ok(raw);
        }
        if let Some(aggregate) = self.issuer.nominals.get(nominal) {
            let source = self
                .issuer
                .stores
                .aggregates
                .get(aggregate)
                .and_then(|row| row.source)
                .expect("issued declaration has a source");
            self.nominals.insert(nominal, aggregate);
            self.pending.push((nominal, aggregate, source));
            return Ok(aggregate);
        }
        let entry = self.inputs.pool.nominal(nominal);
        let kind =
            match entry.kind {
                NominalKind::Struct => backend::AggregateKind::Struct,
                NominalKind::Union => backend::AggregateKind::Union,
                NominalKind::Enum => {
                    let shape = self.inputs.facts.aggregate(nominal).ok_or(
                        LowerError::MissingReadyFacet(FacetKey::AggregateShape(nominal)),
                    )?;
                    if shape.kind == jai_check::AggregateKind::EnumFlags {
                        backend::AggregateKind::EnumFlags
                    } else {
                        backend::AggregateKind::Enum
                    }
                },
                NominalKind::DistinctAlias => {
                    return Err(unsupported("distinct nominal alias shape"));
                },
            };
        let nested_enum = if kind == backend::AggregateKind::Enum {
            self.compiler_field_enum_name(entry.ty)
        } else {
            None
        };
        let abi_name = nested_enum.as_deref().or_else(|| {
            self.abi_names
                .get_or_insert_with(|| {
                    let mut names = FxHashMap::default();
                    for (role, name) in crate::type_info::abi_roles() {
                        if let Some(ty) = self.inputs.facts.abi_type(role) {
                            names.entry(ty).or_insert(name);
                        }
                    }
                    names
                })
                .get(&entry.ty)
                .copied()
        });
        let range = match entry.origin {
            NominalOrigin::Source { range, .. } => range,
            NominalOrigin::BuiltinContext => TextRange::new(0, 0),
        };
        let name = abi_name.unwrap_or_else(|| entry.name.as_str());
        let source = if let Some(name) = abi_name {
            // The public ABI name stays Context, but each observed prefix of
            // its append-only composition needs a distinct declaration key.
            let revision = if self.selection.is_some()
                && self.inputs.facts.abi_type(AbiType::Context) == Some(entry.ty)
            {
                self.inputs.facts.context_extensions().len() as u64
            } else {
                0
            };
            backend::AggregateSourceId::compiler_abi(revision, range, kind, name)
        } else {
            backend::AggregateSourceId::new(1, range)
        };
        let key = backend::AggregateKey {
            kind,
            qualified_name: name.into(),
            source_fingerprint: source.fingerprint,
        };
        let backend_id = if abi_name.is_some() {
            self.issuer.stores.aggregates.declare(key)
        } else {
            self.issuer.stores.aggregates.allocate(key)
        };
        self.issuer
            .stores
            .aggregates
            .set_source(backend_id, source)
            .map_err(|_| LowerError::InvalidInput("aggregate source rejected"))?;
        if nested_enum.is_some() {
            self.issuer
                .stores
                .aggregates
                .get_mut(backend_id)
                .map_err(|_| LowerError::InvalidInput("aggregate completion rejected"))?
                .anonymous = true;
        }
        self.issuer.nominals.insert(nominal, backend_id);
        self.nominals.insert(nominal, backend_id);
        self.pending.push((nominal, backend_id, source));
        Ok(backend_id)
    }

    pub(crate) fn alignment(&self, ty: TypeId) -> Result<u64> {
        Ok(self.layout(ty)?.align)
    }

    /// Follow untouched #no_reset descriptors through their constant backing
    /// until the first allocation placed by CTFE. From there only the VM's
    /// final pointer lanes are authoritative: a write may have replaced an
    /// entire nested descriptor, not just one of its elements.
    pub(crate) fn retained_targets(
        &mut self,
        batch: &[crate::data::PreparedGlobal],
    ) -> Result<jai_vm::machine::RetainedTargets> {
        let mut saved = Vec::new();
        if self.working.is_some() && !self.literal_storage.is_empty() {
            let mut pending = batch
                .iter()
                .filter(|global| global.no_reset)
                .filter_map(crate::data::PreparedGlobal::declared)
                .collect::<Vec<_>>();
            if !pending.is_empty() {
                let mut literals: FxHashMap<_, _> = self
                    .literal_storage
                    .iter_mut()
                    .map(|literal| (literal.symbol.as_str(), (literal.ty, &mut literal.backing)))
                    .collect();
                let mut seen = FxHashSet::default();
                while let Some(id) = pending.pop() {
                    if !seen.insert(id) {
                        continue;
                    }
                    let value =
                        self.issuer
                            .stores
                            .constants
                            .get(id)
                            .ok_or(LowerError::InvalidInput(
                                "saved initializer has no constant",
                            ))?;
                    if let backend::ConstantValue::DataPointer { target, .. } = value
                        && let Some((symbol, (ty, backing))) =
                            literals.remove_entry(target.as_str())
                    {
                        use crate::data::LiteralBacking;
                        match backing {
                            LiteralBacking::TerminatedBytes(_) => {},
                            LiteralBacking::Declared(id) => pending.push(*id),
                            LiteralBacking::Placed(placement) => {
                                if placement.retain() {
                                    saved.push((symbol, ty, &**placement));
                                }
                            },
                        }
                    }
                    pending.extend(value.child_constants());
                }
            }
        }
        let retained = batch.iter().filter_map(|global| match &global.value {
            crate::data::GlobalValue::Retained(value) => {
                Some((global.symbol.as_str(), value.as_ref()))
            },
            crate::data::GlobalValue::Declared(_) => None,
        });
        Ok(jai_vm::machine::MachineValue::retained_targets(
            retained,
            saved,
            &self.issuer.stores,
            self.inputs.target,
        )?)
    }

    fn string_bytes(&self, source: ConstId) -> Result<&'i [u8]> {
        jai_check::rules::const_eval::string_bytes(self.inputs.pool.const_view(source))
            .ok_or(LowerError::InvalidInput("C string without constant bytes"))
    }

    fn literal_default(&mut self, source: ConstId) -> Result<crate::data::LiteralBacking> {
        use crate::data::LiteralBacking;
        if !matches!(
            self.inputs.pool.const_view(source),
            ConstView::Bytes(_) | ConstView::String(_)
        ) {
            return Ok(LiteralBacking::Declared(self.constant(source)?));
        }
        // A counted string may be empty or contain zeros. Append a byte
        // beyond its full extent without changing the Jai string itself.
        let bytes = self.string_bytes(source)?;
        let mut terminated = Vec::with_capacity(bytes.len() + 1);
        terminated.extend_from_slice(bytes);
        terminated.push(0);
        Ok(LiteralBacking::TerminatedBytes(terminated))
    }

    fn literal_pointer(
        &mut self,
        id: ConstId,
        source: ConstId,
        ty: backend::TypeId,
    ) -> Result<backend::ConstantValue> {
        use crate::data::LiteralBacking;
        let backing = if let Some(placement) = self.working.and_then(|machine| {
            let name = crate::data::literal_symbol(self.inputs.execution_owner, id);
            machine.image_backing(&name)
        }) {
            self.pending_literals
                .push((self.literal_storage.len(), source));
            LiteralBacking::Placed(Box::new(placement))
        } else {
            self.literal_default(source)?
        };
        // Defaults can select nested roots first. Native discovery order is
        // local to one product; VM sites must survive separate certifications.
        let target = if self.stage == jai_jir::ExecutableStage::Runtime {
            format!("__jai_view_{}", self.literal_storage.len())
        } else {
            crate::data::literal_symbol(self.inputs.execution_owner, id)
        };
        self.literal_storage.push(crate::data::LiteralStorage {
            site: id,
            symbol: target.clone(),
            ty,
            backing,
        });
        Ok(backend::ConstantValue::DataPointer {
            target,
            addend: backend::ByteAddend::zero(),
        })
    }

    /// Only placed literals can have their declared bytes superseded. After
    /// retained edges close, lower defaults for the rest. They can themselves
    /// introduce other literals and callable dependencies.
    pub(crate) fn select_literal_defaults(&mut self) -> Result<bool> {
        use crate::data::LiteralBacking;
        let mut selected = false;
        while let Some((index, source)) = self.pending_literals.pop() {
            let LiteralBacking::Placed(placement) = &self.literal_storage[index].backing else {
                unreachable!("only placed literals defer initialization");
            };
            if !self.retained_storage.contains(&placement.allocation()) {
                self.literal_storage[index].backing = self.literal_default(source)?;
                selected = true;
            }
        }
        Ok(selected)
    }

    pub(crate) fn global_symbol(&self, symbol: &str) -> String {
        if self.stage == jai_jir::ExecutableStage::CompileTime {
            crate::ctfe_global_symbol(self.inputs.execution_owner, symbol)
        } else {
            symbol.to_owned()
        }
    }

    pub(crate) fn take_reached_static_bodies(&mut self) -> Vec<FacetKey> {
        std::mem::take(&mut self.static_bodies)
    }
    pub(crate) fn take_static_targets(
        &mut self,
    ) -> Vec<(
        backend::ExecutableCallableIdentity,
        jai_jir::NativeFunctionTarget,
    )> {
        std::mem::take(&mut self.static_targets)
    }

    pub(crate) fn layout(&self, ty: TypeId) -> Result<jai_intern::FieldLayoutInput> {
        let pool = self.inputs.pool;
        if self.inputs.facts.abi_type(AbiType::Context) == Some(ty)
            && let Some(storage) = self.inputs.facts.context_storage()
        {
            return Ok(storage);
        }
        if let TypeView::FixedArray { elem, len } = pool.type_view(ty) {
            return Ok(StructLayout::array(self.layout(elem)?, len)
                .map_err(LowerError::Layout)?
                .as_field());
        }
        let id = pool.layout_for(ty).map_err(|error| match error {
            jai_intern::LayoutError::NotReady(missing) => match pool.type_view(missing) {
                TypeView::Nominal(nominal) => {
                    LowerError::MissingReadyFacet(FacetKey::AggregateShape(nominal))
                },
                _ => LowerError::Layout(error),
            },
            _ => LowerError::Layout(error),
        })?;
        pool.layout(id)
            .map(StructLayout::as_field)
            .ok_or(LowerError::InvalidInput("unpublished checked layout"))
    }

    pub(crate) fn constant(&mut self, id: ConstId) -> Result<backend::ConstId> {
        match self.constant_operand(id)? {
            ConstantOperand::Stored(id) => Ok(id),
            ConstantOperand::Initializer(_) => Err(unsupported(
                "initializer constant without an executable body reference",
            )),
        }
    }

    /// Select either stored constant data or a callable that needs the current
    /// executable graph. Cached data does not decode its ConstView again.
    pub(crate) fn constant_operand(&mut self, id: ConstId) -> Result<ConstantOperand> {
        if let Some(raw) = self.constants.get(id) {
            return Ok(ConstantOperand::Stored(raw));
        }
        use backend::ConstantValue as B;
        let value = match self
            .inputs
            .pool
            .try_const_view(id)
            .ok_or(LowerError::InvalidInput("unpublished clean constant"))?
        {
            ConstView::GlobalAddress(address) => {
                let def = address.def;
                let global = self
                    .inputs
                    .facts
                    .global(def)
                    .ok_or(LowerError::MissingReadyFacet(FacetKey::Value(def)))?;
                if matches!(
                    global.initializer,
                    crate::GlobalInitializer::External { .. }
                ) {
                    return Err(unsupported("static addresses of external globals"));
                }
                self.static_globals.push(def);
                B::DataPointer {
                    target: self.global_symbol(&global.symbol),
                    addend: backend::ByteAddend::from_bytes(address.addend.into()),
                }
            },
            ConstView::AbsolutePointer(ty, address) => B::AbsolutePointer {
                ty: self.ty(ty)?,
                address: address.into(),
            },
            ConstView::I64(n) => B::Integer(n.into()),
            ConstView::U64(n) => B::Integer(n.into()),
            ConstView::Wide(n) => B::Integer(if n.is_negative() {
                (n.bits() as i128).into()
            } else {
                n.bits().into()
            }),
            ConstView::F32(n) => B::Float(backend::FloatLiteral::from_bit_pattern(
                backend::FloatBits::F32(n.to_bits()),
            )),
            ConstView::F64(n) | ConstView::Decimal { double: n, .. } => B::Float(
                backend::FloatLiteral::from_bit_pattern(backend::FloatBits::F64(n.to_bits())),
            ),
            ConstView::Bool(value) => B::Bool(value),
            ConstView::Null => B::Null,
            ConstView::String(symbol) => B::String(symbol.as_str().as_bytes().into()),
            ConstView::Bytes(bytes) => B::String(bytes.into()),
            ConstView::CString(pointer) => {
                let bytes = self.string_bytes(pointer.backing)?;
                let byte = self.ty(TypeId::U8)?;
                let array = self.backend_array(byte, bytes.len() as u64 + 1);
                self.literal_pointer(id, pointer.backing, array)?
            },
            ConstView::LiteralPointer(pointer) => {
                let TypeView::Pointer { pointee } = self.inputs.pool.type_view(pointer.ty) else {
                    return Err(LowerError::InvalidInput(
                        "literal address without a pointer type",
                    ));
                };
                let ty = self.ty(pointee)?;
                self.literal_pointer(id, pointer.backing, ty)?
            },
            ConstView::LiteralView(view) => {
                let pool = self.inputs.pool;
                let Some((ty, len)) = pool.literal_array(pool.const_view(view.backing)) else {
                    return Err(LowerError::InvalidInput("literal view without an array"));
                };
                let (_, pointer) = pool.literal_pointer(ty, view.backing, view.owner);
                let data = self.constant(pointer)?;
                B::ArrayDescriptor {
                    ty: self.ty(view.ty)?,
                    data,
                    count: len.into(),
                    capacity: None,
                }
            },
            ConstView::CompilerBytes(view) => {
                let symbol = view.symbol.as_str();
                let target = if self.stage == jai_jir::ExecutableStage::Runtime {
                    symbol.to_owned()
                } else {
                    let name = crate::ctfe_global_symbol(self.inputs.execution_owner, symbol);
                    let end = view
                        .offset
                        .checked_add(view.count)
                        .ok_or(LowerError::InvalidInput("invalid compiler view extent"))?;
                    let extent = self.compiler_views.entry(name.clone()).or_default();
                    *extent = end.max(*extent);
                    name
                };
                let data = self.intern_constant(B::DataPointer {
                    target,
                    addend: backend::ByteAddend::from_bytes(view.offset.into()),
                });
                let ty = self.ty(self
                    .inputs
                    .pool
                    .intern_type(TypeView::Slice { elem: TypeId::U8 }))?;
                B::ArrayDescriptor {
                    ty,
                    data,
                    count: view.count.into(),
                    capacity: None,
                }
            },
            ConstView::TypeInfo(ty) => return self.descriptor(ty).map(ConstantOperand::Stored),
            ConstView::Type(ty) => {
                self.type_values.push(ty);
                B::Type(self.ty(ty)?)
            },
            ConstView::Nominal(id) => {
                let ty = self.inputs.pool.nominal(id).ty;
                self.type_values.push(ty);
                B::Type(self.ty(ty)?)
            },
            ConstView::Placed(placed) => self.ordered_constant(placed)?,
            ConstView::Aggregate(aggregate) => {
                let ty = self.ty(aggregate.ty)?;
                // Keep the variant type on the value, but use its storage shape
                // for field types and the ordinals that do not write storage.
                let storage_type = self.inputs.pool.representation(aggregate.ty);
                if let TypeView::Nominal(nominal) = self.inputs.pool.type_view(storage_type)
                    && let Some(shape) = self.inputs.facts.aggregate(nominal)
                    && shape.backing.is_none()
                {
                    let fields = shape
                        .fields
                        .iter()
                        .zip(&aggregate.elements)
                        .filter(|&(_, &value)| value != ConstId::VOID)
                        .map(|(field, &id)| {
                            self.typed_constant(field.ty, id)
                                .map(|value| (Some(field.name.as_str().into()), value))
                        })
                        .collect::<Result<Vec<_>>>()?;
                    if shape.has_placed_fields() {
                        // VOID means omitted, not a zero write. Only selected
                        // ordinals replace their complete default storage.
                        let mut written = FieldWrites::default();
                        for (index, &value) in aggregate.elements.iter().enumerate() {
                            if value != ConstId::VOID {
                                written.0.entry(index).or_default();
                            }
                        }
                        let base = self.initializer_base(storage_type, &written)?;
                        self.placed_constant(ty, shape, Some(base), fields)?
                    } else {
                        B::Aggregate { ty, fields }
                    }
                } else if let TypeView::FixedArray { elem, .. } =
                    self.inputs.pool.type_view(storage_type)
                {
                    let fields = aggregate
                        .elements
                        .iter()
                        .map(|&id| self.typed_constant(elem, id).map(|value| (None, value)))
                        .collect::<Result<Vec<_>>>()?;
                    B::Aggregate { ty, fields }
                } else {
                    let fields = aggregate
                        .elements
                        .iter()
                        .map(|&id| self.constant(id).map(|value| (None, value)))
                        .collect::<Result<Vec<_>>>()?;
                    let record = B::Aggregate { ty, fields };
                    if let TypeView::DynArray { elem } = self.inputs.pool.type_view(storage_type) {
                        // This is the inline header, not an array of backing elements.
                        // Resolve it once into target storage, preserving relocations.
                        // Explicit null and integer slots do not intern their types.
                        self.pointer(elem)?;
                        self.ty(TypeId::S64)?;
                        self.complete_nominals()?;
                        let header = self.ty(storage_type)?;
                        let storage = backend::aggregate_constant_storage_view(
                            &self.issuer.stores.records(),
                            &self.inputs.target,
                            header,
                            &record,
                        )
                        .map_err(|error| {
                            jai_vm::DataImageError::InvalidValue {
                                path: "resizable array header".into(),
                                message: error.to_string(),
                            }
                        })?;
                        B::Storage { ty, storage }
                    } else {
                        record
                    }
                }
            },
            // Reserve the static image without expanding field or array defaults.
            ConstView::Uninitialized(ty) => B::Storage {
                ty: self.ty(ty)?,
                storage: backend::ConstantStorage::default(),
            },
            ConstView::Default(ty) => {
                return self.default_constant(ty).map(ConstantOperand::Stored);
            },
            ConstView::Initializer(ty) => return Ok(ConstantOperand::Initializer(ty)),
            value @ (ConstView::Proc(proc) | ConstView::RetainedProc { proc, .. }) => {
                let facet =
                    self.inputs
                        .facts
                        .procedure_facet(proc)
                        .ok_or(LowerError::InvalidInput(
                            "unselected procedure in static constant",
                        ))?;
                if let ConstView::RetainedProc { revision, .. } = value
                    && facet != FacetKey::Body(proc, revision)
                {
                    return Err(LowerError::StaleRunProcedure);
                }
                let (selected, ready) = crate::certify::selection_info(self, self.stage, facet)?;
                let signature = self
                    .inputs
                    .pool
                    .intern_type(TypeView::Procedure(ready.signature));
                let ty = self.ty(signature)?;
                let callable = selected
                    .key
                    .callable_identity()
                    .ok_or(LowerError::InvalidInput(
                        "static callable target has no identity",
                    ))?;
                self.static_bodies.push(facet);
                self.static_targets.push((
                    callable.clone(),
                    jai_jir::NativeFunctionTarget::Body(selected.key),
                ));
                B::Procedure {
                    symbol: selected.name,
                    ty,
                    callable,
                }
            },
            ConstView::ForeignProc(def) => {
                let (proc, provider) = crate::foreign::select(self, def)?;
                let sig = self.signature(proc.signature)?;
                let ty = self.ty(self
                    .inputs
                    .pool
                    .intern_type(TypeView::Procedure(proc.signature)))?;
                let callable = if let Some(provider) = provider {
                    let identity = provider.callable_identity();
                    if self.stage == jai_jir::ExecutableStage::CompileTime
                        && let Some(previous) = self
                            .ctfe_foreign
                            .insert(identity.clone(), Arc::clone(&provider))
                        && previous != provider
                    {
                        return Err(LowerError::InvalidInput(
                            "inconsistent foreign initializer providers",
                        ));
                    }
                    identity
                } else {
                    backend::ExecutableCallableIdentity {
                        origin: backend::ExecutableCallableOrigin::Declaration {
                            provider: proc.provider,
                            body_slot: proc.provider.declaration_slot,
                            body_fingerprint: proc.provider.declaration_fingerprint,
                        },
                        specialization: None,
                    }
                };
                self.static_targets.push((
                    callable.clone(),
                    jai_jir::NativeFunctionTarget::External(Box::new(
                        jai_jir::NativeForeignAddress {
                            provider: proc.provider,
                            library: proc.library,
                            symbol: proc.symbol.clone(),
                            signature: sig,
                        },
                    )),
                ));
                B::Procedure {
                    symbol: proc.symbol,
                    ty,
                    callable,
                }
            },
            ConstView::Code(id) => {
                if self.stage != jai_jir::ExecutableStage::CompileTime {
                    return Err(unsupported("Code value in a native body"));
                }
                let graph = self
                    .inputs
                    .facts
                    .code_tree(id)?
                    .ok_or_else(|| unsupported("unavailable workspace Code capture"))?;
                let pin = graph.primary();
                let owner = pin.owner().into();
                let handle = jai_codetree::CodeHandle {
                    version: pin.version(),
                    root: pin.root,
                };
                self.code_trees.extend(graph.pins().cloned());
                B::Code { owner, handle }
            },
            ConstView::Void | ConstView::Error => {
                return Err(LowerError::InvalidInput(
                    "a non-value constant escaped checking",
                ));
            },
        };
        let mapped = self.intern_constant(value);
        self.constants.insert(id, mapped);
        Ok(ConstantOperand::Stored(mapped))
    }

    pub(crate) fn descriptor_slot(
        &mut self,
        elem: TypeId,
        dynamic: bool,
        step: jai_check::PlaceStep,
    ) -> Result<Option<(&'static str, TypeId, u64)>> {
        use jai_check::PlaceStep;
        let (field, ty) = match step {
            PlaceStep::Count => ("count", TypeId::S64),
            PlaceStep::Data => (
                "data",
                self.inputs
                    .pool
                    .intern_type(TypeView::Pointer { pointee: elem }),
            ),
            PlaceStep::Capacity if dynamic => ("allocated", TypeId::S64),
            PlaceStep::Allocator if dynamic => (
                "allocator",
                self.abi_type(AbiType::Descriptor("Allocator"))?,
            ),
            _ => return Ok(None),
        };
        let offset = backend::descriptor_field_offset(&self.inputs.target, field)
            .expect("backend descriptor field spelling");
        Ok(Some((field, ty, offset)))
    }

    /// The checker has already ordered inherited and union defaults
    /// before the explicit stores. Resolve paths, not source syntax.
    fn ordered_constant(
        &mut self,
        placed: &jai_intern::consts::PlacedConst,
    ) -> Result<backend::ConstantValue> {
        let pool = self.inputs.pool;
        let ty = self.ty(placed.ty)?;
        let mut written = FieldWrites::default();
        for path in &placed.paths {
            written.insert(path);
        }
        let inherited = placed.paths.first().is_some_and(|path| path.is_empty());
        let base = if inherited {
            self.typed_constant(placed.ty, placed.values[0])?
        } else {
            self.initializer_base(pool.representation(placed.ty), &written)?
        };
        let mut stores = vec![(0, ty, base)];
        for (path, &id) in placed
            .paths
            .iter()
            .zip(&placed.values)
            .skip(usize::from(inherited))
        {
            let mut field_ty = placed.ty;
            let mut offset = 0;
            for &index in path {
                let index = index as usize;
                field_ty = match pool.type_view(pool.representation(field_ty)) {
                    TypeView::FixedArray { elem, .. } => {
                        offset += index as u64 * self.layout(elem)?.size;
                        elem
                    },
                    TypeView::DynArray { elem } => {
                        let step = descriptor_step(index as u32).ok_or(
                            LowerError::InvalidInput("invalid descriptor initializer ordinal"),
                        )?;
                        let (_, slot_ty, delta) = self
                            .descriptor_slot(elem, true, step)?
                            .expect("dynamic descriptor initializer step");
                        offset += delta;
                        slot_ty
                    },
                    TypeView::Nominal(nominal) => {
                        let shape = self.inputs.facts.aggregate(nominal).ok_or(
                            LowerError::MissingReadyFacet(FacetKey::AggregateShape(nominal)),
                        )?;
                        let field = &shape.fields[index];
                        offset += field.offset;
                        field.ty
                    },
                    _ => return Err(LowerError::InvalidInput("invalid placed initializer path")),
                };
            }
            let value = if matches!(pool.const_view(id), ConstView::Default(_)) {
                self.initializer_base(field_ty, written.subtree(path))?
            } else {
                self.typed_constant(field_ty, id)?
            };
            stores.push((offset, self.ty(field_ty)?, value));
        }
        self.complete_nominals()?;
        let error = |why: backend::ConstantStorageError| {
            LowerError::Data(Box::new(jai_vm::DataImageError::InvalidValue {
                path: pool.display_type(placed.ty).to_string(),
                message: why.to_string(),
            }))
        };
        let records = self.issuer.stores.records();
        let mut storage =
            backend::ConstantStorageBuilder::zeroed(&records, &self.inputs.target, ty)
                .map_err(error)?;
        for (offset, slot, value) in stores {
            storage
                .write(&records, &self.inputs.target, offset, slot, value)
                .map_err(error)?;
        }
        Ok(storage.finish())
    }

    // A #place field writes into an earlier member just as an explicitly
    // initialized #overlay can. Resolve writes in declaration order before
    // either backend treats a record as a list of independent values.
    fn placed_constant(
        &mut self,
        ty: backend::TypeId,
        shape: &jai_check::AggregateShape,
        base: Option<backend::ConstId>,
        fields: Vec<(Option<String>, backend::ConstId)>,
    ) -> Result<backend::ConstantValue> {
        self.complete_nominals()?;
        backend::normalize_aggregate_constant(
            &self.issuer.stores.records(),
            &self.inputs.target,
            ty,
            base,
            fields,
        )
        .map_err(|error| {
            jai_vm::DataImageError::InvalidValue {
                path: self.inputs.pool.nominal(shape.nominal).name.as_str().into(),
                message: error.to_string(),
            }
            .into()
        })
    }

    pub(crate) fn default_constant(&mut self, ty: TypeId) -> Result<backend::ConstId> {
        self.initializer_base(ty, &FieldWrites::default())
    }

    /// Compute coverage only for records with overlapping storage. A nested
    /// path is not a whole-field store: its parent still needs a seed.
    fn placed_writes(
        &self,
        shape: &jai_check::AggregateShape,
        written: &FieldWrites,
    ) -> Result<Vec<(u64, u64)>> {
        let mut spans = Vec::new();
        for (&index, child) in &written.0 {
            if child.0.is_empty() {
                let field = &shape.fields[index];
                let end = field.offset + self.layout(field.ty)?.size;
                spans.push((field.offset, end));
            }
        }
        spans.sort_unstable();
        spans.dedup_by(|next, previous| {
            if next.0 > previous.1 {
                return false;
            }
            previous.1 = previous.1.max(next.1);
            true
        });
        Ok(spans)
    }

    /// A later whole-field store supersedes that field's default, including
    /// any relocations. Keep other writes in declaration order: overlapping
    /// fields may still supply bytes outside the selected destination.
    pub(crate) fn initializer_base(
        &mut self,
        ty: TypeId,
        written: &FieldWrites,
    ) -> Result<backend::ConstId> {
        self.initializer_seed(ty, written, true)
    }

    /// Forwarding the ambient pointer requires storage and base services, not
    /// the callbacks of every #add_context record. The selected graph decides
    /// whether to install those defaults before the first push.
    pub(crate) fn entry_context_seed(&mut self, context: TypeId) -> Result<backend::ConstId> {
        let complete = self.inputs.facts.context_extensions().is_empty();
        self.initializer_seed(context, &FieldWrites::default(), complete)
    }

    fn initializer_seed(
        &mut self,
        ty: TypeId,
        written: &FieldWrites,
        include_extensions: bool,
    ) -> Result<backend::ConstId> {
        let complete = include_extensions && written.0.is_empty();
        if complete && let Some(id) = self.defaults.get(ty) {
            return Ok(id);
        }
        use backend::ConstantValue as C;
        let backend_ty = self.ty(ty)?;
        let zero_storage = || C::Storage {
            ty: backend_ty,
            storage: backend::ConstantStorage::default(),
        };
        let value = match self.inputs.pool.type_view(ty) {
            TypeView::Bool => C::Bool(false),
            TypeView::String => C::String(Vec::new()),
            TypeView::Int { .. } => C::Integer(0.into()),
            TypeView::Float { bits: 32 } => C::Float(backend::FloatLiteral::from_bit_pattern(
                backend::FloatBits::F32(0),
            )),
            TypeView::Float { .. } => C::Float(backend::FloatLiteral::from_bit_pattern(
                backend::FloatBits::F64(0),
            )),
            TypeView::Type | TypeView::Null | TypeView::Pointer { .. } | TypeView::Procedure(_) => {
                C::Null
            },
            TypeView::Variant { underlying, .. } => {
                let inner = self.initializer_base(underlying, written)?;
                self.issuer
                    .stores
                    .constants
                    .get(inner)
                    .expect("default entered builder")
                    .clone()
            },
            TypeView::Nominal(nominal) => {
                let shape =
                    self.inputs
                        .facts
                        .aggregate(nominal)
                        .ok_or(LowerError::MissingReadyFacet(FacetKey::AggregateShape(
                            nominal,
                        )))?;
                if shape.backing.is_some() {
                    C::Integer(0.into())
                } else {
                    let placed = shape.has_placed_fields();
                    let spans = if placed && !complete {
                        self.placed_writes(shape, written)?
                    } else {
                        Vec::new()
                    };
                    let payload_start = usize::from(shape.tagged);
                    let selects_payload = shape.kind == jai_check::AggregateKind::Union
                        && written.0.keys().any(|&index| index >= payload_start);
                    let mut fields = Vec::new();
                    for (index, field) in shape.fields.iter().enumerate() {
                        let child = written.child(index);
                        // Only the chosen union arm can contribute a default.
                        if selects_payload && index >= payload_start && child.is_none() {
                            continue;
                        }
                        // An explicit partial initializer constructs an independent
                        // field even if the declaration skips default construction.
                        // Aliases instead retain bytes from the backing field.
                        let partial = field.positional && child.is_some();
                        if field.default.is_none()
                            && (shape.kind == jai_check::AggregateKind::Union
                                || !(field.has_implicit_default() || partial))
                        {
                            continue;
                        }
                        // A write through an alias kills the default only if
                        // it covers every byte, including any relocation.
                        let before = spans.partition_point(|&(start, _)| start <= field.offset);
                        if before != 0
                            && spans[before - 1].1 > field.offset
                            && spans[before - 1].1 >= field.offset + self.layout(field.ty)?.size
                        {
                            continue;
                        }
                        let value = match child {
                            Some(child) if child.0.is_empty() => continue,
                            Some(child) if field.default.is_none() => {
                                self.initializer_base(field.ty, child)?
                            },
                            _ => self.field_default(field.ty, field.default)?,
                        };
                        fields.push((Some(field.name.as_str().into()), value));
                    }
                    if include_extensions
                        && self.inputs.facts.abi_type(AbiType::Context) == Some(ty)
                    {
                        for field in self.inputs.facts.context_extensions() {
                            let value = self.field_default(field.ty, field.default)?;
                            fields.push((Some(field.name.as_str().into()), value));
                        }
                    }
                    if placed {
                        self.placed_constant(backend_ty, shape, None, fields)?
                    } else {
                        C::Aggregate {
                            ty: backend_ty,
                            fields,
                        }
                    }
                }
            },
            TypeView::FixedArray { elem, len } => {
                let mut fields = Vec::new();
                // Implicit storage defaults are zero; materialize repetitions only
                // when the element has a nonzero authored default.
                if len != 0 && self.has_explicit_default(elem)? {
                    let count = usize::try_from(len)
                        .map_err(|_| LowerError::InvalidInput("array default extent overflows"))?;
                    // Even one untouched element requires the full default.
                    // Reuse the cached array in that case, also for sparse
                    // paths into repeated nested arrays.
                    if !complete && written.0.len() < count {
                        return self.default_constant(ty);
                    }
                    fields
                        .try_reserve_exact(count)
                        .map_err(|_| LowerError::InvalidInput("array default cannot be staged"))?;
                    if complete {
                        let value = self.default_constant(elem)?;
                        fields.resize(count, (None, value));
                    } else {
                        // Every element has a checked write. Preserve indices
                        // with typed zero storage for whole replacements.
                        for index in 0..count {
                            let child = written.child(index).expect("checked array index");
                            let value = if child.0.is_empty() {
                                let ty = self.ty(elem)?;
                                self.intern_constant(C::Storage {
                                    ty,
                                    storage: backend::ConstantStorage::default(),
                                })
                            } else {
                                self.initializer_base(elem, child)?
                            };
                            fields.push((None, value));
                        }
                    }
                }
                C::Aggregate {
                    ty: backend_ty,
                    fields,
                }
            },
            // A vacant VM syntax slot is zero storage, not a syntax handle
            // to capture or serialize into a global initializer.
            TypeView::Code if self.stage == jai_jir::ExecutableStage::CompileTime => zero_storage(),
            // A global void marker has a symbol and an address, but
            // contributes no scalar value or relocation to its image.
            TypeView::Void | TypeView::Slice { .. } | TypeView::DynArray { .. } | TypeView::Any => {
                zero_storage()
            },
            _ => return Err(unsupported("default construction for non-storage type")),
        };
        let result = self.intern_constant(value);
        if complete {
            self.defaults.insert(ty, result);
        }
        Ok(result)
    }

    pub(crate) fn typed_constant(
        &mut self,
        expected: TypeId,
        id: ConstId,
    ) -> Result<backend::ConstId> {
        let pool = self.inputs.pool;
        let value = pool.try_const_view(id);
        if let TypeView::Float { bits } = pool.type_view(expected)
            && let Some(value) = value
        {
            use backend::FloatBits;
            let rounded = match (bits, value) {
                (32, ConstView::F32(_)) | (64, ConstView::F64(_)) => return self.constant(id),
                (32, _) => value.numeric_f32().map(|n| FloatBits::F32(n.to_bits())),
                (64, _) => value.numeric_f64().map(|n| FloatBits::F64(n.to_bits())),
                _ => None,
            };
            if let Some(bits) = rounded {
                return Ok(self.intern_constant(backend::ConstantValue::Float(
                    backend::FloatLiteral::from_bit_pattern(bits),
                )));
            }
        }
        if let Some(ConstView::Aggregate(aggregate)) = value
            && let storage @ (TypeView::Slice { .. } | TypeView::DynArray { .. }) =
                pool.type_view(pool.representation(expected))
            && matches!(pool.type_view(aggregate.ty), TypeView::FixedArray { .. })
        {
            if aggregate.elements.is_empty() {
                return self.default_constant(expected);
            }
            let data = self.constant(id)?;
            let ty = self.ty(expected)?;
            let count = aggregate.elements.len();
            let capacity = matches!(storage, TypeView::DynArray { .. }).then_some(count.into());
            return Ok(
                self.intern_constant(backend::ConstantValue::ArrayDescriptor {
                    ty,
                    data,
                    count: count.into(),
                    capacity,
                }),
            );
        }
        self.constant(id)
    }

    pub(crate) fn field_default(
        &mut self,
        ty: TypeId,
        value: Option<ConstId>,
    ) -> Result<backend::ConstId> {
        if let Some(value) = value {
            self.typed_constant(ty, value)
        } else {
            self.default_constant(ty)
        }
    }

    fn has_explicit_default(&mut self, ty: TypeId) -> Result<bool> {
        if let Some(value) = self.explicit_defaults.get(ty) {
            return Ok(value);
        }
        enum Work {
            Visit(TypeId),
            Finish(TypeId, usize),
        }
        // Checked by-value type edges form a DAG. Memoize each completed
        // subgraph; in particular, repeated fields must not multiply work.
        let mut work = vec![Work::Visit(ty)];
        let mut values = Vec::new();
        while let Some(step) = work.pop() {
            match step {
                Work::Visit(ty) => {
                    if let Some(value) = self.explicit_defaults.get(ty) {
                        values.push(value);
                        continue;
                    }
                    work.push(Work::Finish(ty, values.len()));
                    match self.inputs.pool.type_view(ty) {
                        TypeView::Nominal(nominal) => {
                            let facts = self.inputs.facts;
                            let shape =
                                facts
                                    .aggregate(nominal)
                                    .ok_or(LowerError::MissingReadyFacet(
                                        FacetKey::AggregateShape(nominal),
                                    ))?;
                            let extensions = if facts.abi_type(AbiType::Context) == Some(ty) {
                                facts.context_extensions()
                            } else {
                                &[]
                            };
                            let fields = shape
                                .fields
                                .iter()
                                .map(|f| (f.default, f.ty, f.has_implicit_default()))
                                .chain(extensions.iter().map(|f| (f.default, f.ty, true)));
                            for (default, field_ty, implicit) in fields {
                                if default.is_some() {
                                    values.push(true);
                                    break;
                                }
                                if shape.kind != jai_check::AggregateKind::Union && implicit {
                                    work.push(Work::Visit(field_ty));
                                }
                            }
                        },
                        TypeView::FixedArray { elem, len } if len != 0 => {
                            work.push(Work::Visit(elem));
                        },
                        TypeView::Variant { underlying, .. } => work.push(Work::Visit(underlying)),
                        _ => {},
                    }
                },
                Work::Finish(ty, start) => {
                    let value = values.drain(start..).any(|value| value);
                    self.explicit_defaults.insert(ty, value);
                    values.push(value);
                },
            }
        }
        Ok(values.pop().expect("postorder produced one result"))
    }

    pub(crate) fn intern_constant(&mut self, value: backend::ConstantValue) -> backend::ConstId {
        self.issuer.stores.constants.intern(value)
    }

    pub(crate) fn boolean(&self, id: backend::ConstId) -> Option<bool> {
        match self.issuer.stores.constants.get(id)? {
            backend::ConstantValue::Bool(value) => Some(*value),
            _ => None,
        }
    }

    /// Encode reflection slots through the same relocatable constant storage
    /// as ordinary static data. Slot offsets and denotations come from Type_Info.
    pub(crate) fn reflection_storage(
        &mut self,
        ty: backend::TypeId,
        infos: &backend::TypeInfoGraph,
        entries: &[backend::TypeInfoConstantStorageEntry],
    ) -> Result<(backend::ConstId, u64)> {
        let target = self.inputs.target;
        let error = |why: backend::ConstantStorageError| {
            LowerError::Data(Box::new(jai_vm::DataImageError::InvalidValue {
                path: "Type_Info_Struct.constant_storage".to_owned(),
                message: why.to_string(),
            }))
        };
        let mut storage =
            backend::ConstantStorageBuilder::zeroed(&self.issuer.stores.records(), &target, ty)
                .map_err(error)?;
        let mut alignment = 1;
        for entry in entries {
            let info = infos.get(entry.ty).ok_or(LowerError::InvalidInput(
                "missing Type_Info constant slot type",
            ))?;
            alignment = alignment.max(info.align);
            let value = match &entry.value {
                backend::TypeInfoConstant::Type(named) => backend::ConstantValue::DataPointer {
                    target: named.image_symbol(),
                    addend: backend::ByteAddend::zero(),
                },
                backend::TypeInfoConstant::Value(value) => value.clone(),
            };
            let source = self.intern_constant(value);
            storage
                .write(
                    &self.issuer.stores.records(),
                    &target,
                    entry.offset,
                    info.source.ty.type_id(),
                    source,
                )
                .map_err(error)?;
        }
        let constant = self.intern_constant(storage.finish());
        Ok((constant, alignment))
    }

    pub(crate) fn reflection_constant(
        &self,
        id: backend::ConstId,
    ) -> Result<backend::ConstantValue> {
        self.issuer
            .stores
            .constants
            .get(id)
            .cloned()
            .ok_or(LowerError::InvalidInput("missing reflection constant"))
    }

    pub(crate) fn reflection_field_type(
        &self,
        ty: backend::TypeId,
        name: &str,
    ) -> Result<backend::TypeId> {
        if let Some(backend::Type::Aggregate { definition, .. }) = self.issuer.stores.types.get(ty)
            && let Some(record) = self.issuer.stores.aggregates.get(*definition)
            && let Ok(Some(field)) = record.field_member_named(name)
            && let Some(ty) = field.ty()
        {
            return Ok(ty);
        }
        Err(LowerError::InvalidInput(
            "reflection ABI record is missing a required field",
        ))
    }

    pub(crate) fn reflection_element_type(&self, ty: backend::TypeId) -> Result<backend::TypeId> {
        match self.issuer.stores.types.get(ty) {
            Some(backend::Type::ArrayView { element }) => Ok(*element),
            _ => Err(LowerError::InvalidInput(
                "reflection ABI field is not an array view",
            )),
        }
    }

    pub(crate) fn backend_array(
        &mut self,
        element: backend::TypeId,
        length: u64,
    ) -> backend::TypeId {
        self.issuer
            .stores
            .types
            .intern(backend::Type::FixedArray { element, length })
    }

    pub(crate) fn type_table(&mut self, ty: TypeId) -> Result<backend::ConstId> {
        let ty = self.ty(ty)?;
        self.observes_type_table = true;
        let element = self.reflection_element_type(ty)?;
        let mut fields = Vec::new();
        let mut seen = rustc_hash::FxHashSet::default();
        for source in self.inputs.facts.type_table() {
            let descriptor = self.descriptor(source)?;
            if seen.insert(descriptor) {
                fields.push((None, descriptor));
            }
        }
        let count = fields.len();
        let array = self.backend_array(element, count as u64);
        let data = self.intern_constant(backend::ConstantValue::Aggregate { ty: array, fields });
        Ok(
            self.intern_constant(backend::ConstantValue::ArrayDescriptor {
                ty,
                data,
                count: count.into(),
                capacity: None,
            }),
        )
    }

    pub(crate) fn trace_procedure(
        &self,
        ready: &crate::ReadyBody<'_>,
        sig: SignatureId,
    ) -> Option<&'a str> {
        if !ready.policy.is_no_call() && self.definition(sig).has_context() {
            self.inputs.facts.trace_procedure(ready.body.proc)
        } else {
            None
        }
    }

    pub(crate) fn descriptor_tag(&self, ty: TypeId) -> Option<u32> {
        self.issuer
            .reflection
            .get(self.reflected.get(ty)?)?
            .kind
            .tag()
    }

    /// Use the actual executable parameter order (pack insertion and Code
    /// erasure have already happened). No new type demands for this query.
    pub(crate) fn any_parameters(
        &self,
        id: SignatureId,
    ) -> impl Iterator<Item = (usize, crate::any_flow::Origin)> {
        use crate::any_flow::Origin;
        let types = &self.issuer.stores.types;
        let any = backend::Type::Primitive(backend::PrimitiveType::Any);
        self.definition(id)
            .parameters
            .iter()
            .enumerate()
            .filter_map(move |(slot, &ty)| match types.get(ty)? {
                ty if *ty == any => Some((slot, Origin::Item)),
                backend::Type::ArrayView { element } if types.get(*element) == Some(&any) => {
                    Some((slot, Origin::Pack))
                },
                _ => None,
            })
    }

    pub(crate) fn descriptor(&mut self, ty: TypeId) -> Result<backend::ConstId> {
        let id = self.reflect(ty)?;
        Ok(self.intern_constant(backend::ConstantValue::TypeInfo {
            owner: self.inputs.execution_owner,
            id,
        }))
    }

    fn prepare_descriptor(&mut self, ty: TypeId) -> Result<backend::TypeId> {
        let backend_ty = self.ty(ty)?;
        if !self.reflection_abi_prepared {
            // The schema is a single demand. Park once for all visible
            // shapes; nested Flags can appear after their owners publish.
            let mut missing = None;
            let mut siblings = Vec::new();
            for role in std::iter::once(AbiType::TypeInfo).chain(
                crate::reflection_descriptors()
                    .skip(1)
                    .map(AbiType::Descriptor),
            ) {
                let Some(id) = self.inputs.facts.abi_type(role) else {
                    if role == AbiType::TypeInfo {
                        return Err(LowerError::MissingAbiType(role));
                    }
                    continue;
                };
                if let TypeView::Nominal(nominal) = self.inputs.pool.type_view(id)
                    && self.inputs.facts.aggregate(nominal).is_none()
                {
                    let key = FacetKey::AggregateShape(nominal);
                    if *missing.get_or_insert(key) != key {
                        siblings.push(key);
                    }
                } else if missing.is_none() {
                    self.register_abi_type(id)?;
                }
            }
            if let Some(first) = missing {
                return Err(LowerError::MissingDescriptorSources { first, siblings });
            }
            self.issuer
                .reflection
                .set_metadata_owner(self.inputs.execution_owner);
            self.reflection_abi_prepared = true;
        }
        self.complete_nominals()?;
        self.select_applications(backend_ty)?;
        Ok(backend_ty)
    }

    fn reflect(&mut self, ty: TypeId) -> Result<backend::TypeInfoId> {
        if let Some(id) = self.reflected.get(ty) {
            return Ok(id);
        }
        let backend_ty = self.prepare_descriptor(ty).map_err(|error| match error {
            // A cold field or nested declaration needs a layout, not an
            // executable walk of its callbacks and contextual initializers.
            LowerError::MissingReadyFacet(
                first @ (FacetKey::AggregateShape(_) | FacetKey::TemplateShape(_)),
            ) => LowerError::MissingDescriptorSources {
                first,
                siblings: Vec::new(),
            },
            other => other,
        })?;
        let id = self
            .issuer
            .reflection
            .type_info_with_applications(
                &mut self.issuer.stores,
                backend_ty,
                &self.inputs.target,
                &self.template_inputs.applications,
            )
            .map_err(|error| LowerError::Reflect {
                root: self.inputs.pool.display_type(ty).to_string().into(),
                error: Box::new(error),
            })?;
        self.reflected.insert(ty, id);
        if let Some(selection) = &mut self.selection {
            let mut pending = vec![id];
            while let Some(record) = pending.pop() {
                if selection.seen.insert(record) {
                    selection.records.push(record);
                    pending.extend(
                        self.issuer
                            .reflection
                            .get(record)
                            .expect("issued descriptor")
                            .data
                            .referenced_type_infos(),
                    );
                }
            }
        }
        Ok(id)
    }

    pub(crate) fn select_ctfe_types(
        &mut self,
        input: &[TypeId],
        remap: &mut TypeRemap,
        roots: &mut Vec<(backend::TypeId, backend::TypeInfoId)>,
    ) -> Result<()> {
        for ty in input
            .iter()
            .copied()
            .chain(std::mem::take(&mut self.type_values))
        {
            if remap.clean_to_backend(ty).is_none() {
                let lowered = self.ty(ty)?;
                let descriptor = self.reflect(ty)?;
                remap.insert(self.issuer.stores.owner_id(), ty, lowered)?;
                roots.push((lowered, descriptor));
            }
        }
        Ok(())
    }

    /// A CTFE call can return a reflected child (e.g. a member's type) that no
    /// Type literal named. Only translate descriptors already issued in this
    /// product; the mapping itself cannot request reflection or grant access.
    pub(crate) fn map_descriptor_types(
        &self,
        remap: &mut TypeRemap,
        initializers: &FxHashMap<TypeId, crate::certify::SelectedBody>,
        selected: &mut Vec<(backend::TypeId, TypeId)>,
    ) -> Result<()> {
        let Some(selection) = &self.selection else {
            return Ok(());
        };
        if selection.records.is_empty() && initializers.is_empty() {
            return Ok(());
        }
        // A selected declaration descriptor denotes its structural signature
        // even if the canonical descriptor was never requested in this product.
        let described: FxHashSet<_> = selection
            .records
            .iter()
            .map(|&id| {
                self.issuer
                    .reflection
                    .get(id)
                    .expect("selected descriptor")
                    .source
                    .ty
                    .type_id()
            })
            .collect();
        for &(clean, lowered) in self.types.0.iter() {
            let reflected = described.contains(&lowered);
            if reflected && self.recovers_descriptor_types {
                remap.insert(self.issuer.stores.owner_id(), clean, lowered)?;
            }
            if reflected || initializers.contains_key(&clean) {
                selected.push((lowered, clean));
            }
        }
        Ok(())
    }

    pub(crate) fn complete_nominals(&mut self) -> Result<()> {
        while let Some(&(nominal, aggregate, source)) = self.pending.get(self.next_nominal) {
            self.next_nominal += 1;
            self.finish_nominal(nominal, aggregate, source)?;
        }
        Ok(())
    }

    /// Once emitted instructions stop adding records, take the newly reached
    /// aggregates that need an initializer relocation in their descriptor.
    pub(crate) fn reflected_initializers<const NATIVE: bool>(
        &mut self,
        next: &mut usize,
    ) -> Result<Vec<(backend::TypeInfoId, TypeId)>> {
        if NATIVE {
            for ty in std::mem::take(&mut self.type_values) {
                self.reflect(ty)?;
            }
        }
        let count = self
            .selection
            .as_ref()
            .map_or_else(|| self.issuer.reflection.len(), |s| s.records.len());
        let mut initializers = Vec::new();
        for index in *next..count {
            let id = self
                .selection
                .as_ref()
                .map_or(backend::TypeInfoId::Interned(index as u32), |s| {
                    s.records[index]
                });
            let info = self.issuer.reflection.get(id).expect("issued descriptor");
            if let Some(&ty) = self.reflected_aggregates.get(&info.source.ty.type_id())
                && self.has_explicit_default(ty)?
                && jai_check::rules::const_eval::nonzero_default(self.inputs.pool, ty, |nominal| {
                    self.inputs
                        .facts
                        .aggregate(nominal)
                        .ok_or(LowerError::MissingReadyFacet(FacetKey::AggregateShape(
                            nominal,
                        )))
                })?
            {
                initializers.push((id, ty));
            }
        }
        *next = count;
        Ok(initializers)
    }

    pub(crate) fn finish(
        mut self,
        initializers: &FxHashMap<backend::TypeInfoId, jai_vm::Value>,
    ) -> Result<(
        backend::SemanticStoresImage,
        Vec<backend::TypeId>,
        crate::type_info::Reflection,
    )> {
        self.complete_nominals()?;
        let infos = if let Some(selection) = self.selection.take() {
            self.issuer
                .reflection
                .select_records(&mut selection.records.into_iter())
        } else {
            std::mem::take(&mut self.issuer.reflection).into_frozen()
        };
        let mut reflection = crate::type_info::encode(&mut self, infos, initializers)?;
        reflection.retained = self.retained_descriptors;
        let stores = self.issuer.stores.snapshot();
        Ok((stores, self.abi_layouts, reflection))
    }

    // A default can mention a Type not visible in its field's storage type
    // (e.g. a nested type_info(Context)). Walk only the type dependencies:
    // lowering the whole constant here would select unrelated callbacks.
    fn default_type_edges(&mut self, shape: &jai_check::AggregateShape) -> Result<()> {
        let mut pending = smallvec::SmallVec::<[ConstId; 8]>::new();
        let mut seen = FxHashSet::default();
        let pool = self.inputs.pool;
        let parent = self.ty(shape.ty)?;
        for value in shape.fields.iter().filter_map(|field| field.default) {
            pending.push(value);
            while let Some(value) = pending.pop() {
                let ty = match pool.const_view(value) {
                    ConstView::Placed(placed) => {
                        if seen.insert(value) {
                            pending.extend_from_slice(&placed.values);
                        }
                        continue;
                    },
                    ConstView::Aggregate(aggregate) => {
                        if seen.insert(value) {
                            pending.extend_from_slice(&aggregate.elements);
                        }
                        continue;
                    },
                    ConstView::LiteralView(view) | ConstView::LiteralPointer(view) => {
                        if seen.insert(value) {
                            pending.push(view.backing);
                        }
                        continue;
                    },
                    ConstView::Type(ty) | ConstView::TypeInfo(ty) => ty,
                    ConstView::Nominal(id) => pool.nominal(id).ty,
                    _ => continue,
                };
                if seen.insert(value) {
                    let child = self.ty(ty)?;
                    self.issuer.default_types.push((parent, child));
                }
            }
        }
        Ok(())
    }

    fn field_initialization(default: Option<ConstId>) -> backend::FieldInitialization {
        // Both normal construction and reflected initializers lower the
        // checked value. Layout needs only the presence of a default.
        if default.is_some() {
            backend::FieldInitialization::LoweredAtUse
        } else {
            backend::FieldInitialization::ImplicitDefault
        }
    }

    fn finish_nominal(
        &mut self,
        nominal: NominalId,
        aggregate: backend::AggregateId,
        source: backend::AggregateSourceId,
    ) -> Result<()> {
        let Some(shape) = self.inputs.facts.aggregate(nominal) else {
            if let Some(template) = self
                .inputs
                .facts
                .template_shape(nominal)
                .map_err(LowerError::MissingReadyFacet)?
            {
                return self.finish_template(template, aggregate, source);
            }
            return Err(LowerError::MissingReadyFacet(FacetKey::AggregateShape(
                nominal,
            )));
        };
        // Hiding members does not change construction through the descriptor.
        if shape.backing.is_none() && shape.default_conflict.is_none() {
            let ty = self.ty(shape.ty)?;
            self.reflected_aggregates.insert(ty, shape.ty);
        }
        // An issued declaration is immutable, but the dependencies of its
        // stored constants (Code, Type, storage and callees) belong to this
        // executable. Admit them once per reached declaration, including
        // nested types, without rebuilding or mutating the shared definition.
        let issued = self
            .issuer
            .stores
            .aggregates
            .get(aggregate)
            .expect("reserved declaration")
            .source_complete;
        if !issued && self.stage == jai_jir::ExecutableStage::CompileTime && shape.backing.is_none()
        {
            self.default_type_edges(shape)?;
        }
        let backing = shape.backing.map(|ty| self.ty(ty)).transpose()?;
        let mut variants = backend::EnumMemberBuilder::new();
        for (index, variant) in shape.variants.iter().enumerate() {
            let index = u32::try_from(index)
                .map_err(|_| LowerError::InvalidInput("too many enum members"))?;
            let member = backend::AggregateMemberId {
                source,
                range: source.range,
                ordinal: index,
            };
            let value = self.constant(variant.value)?;
            if issued {
                continue;
            }
            variants
                .push(backend::AggregateMemberRecord::compiler_owned(
                    member,
                    variant.spelling().into(),
                    backend::EnumValue { value },
                ))
                .map_err(|_| LowerError::InvalidInput("invalid checked enum members"))?;
        }
        let mut fields = backend::AggregateBodyMemberBuilder::default();
        let tag = if shape.tagged {
            let field = &shape.fields[0];
            Some(backend::UnionTag {
                name: field.name.as_str().into(),
                ty: self.ty(field.ty)?,
                default: field
                    .default
                    .map(|value| self.typed_constant(field.ty, value))
                    .transpose()?
                    .into(),
                inferred: false,
            })
        } else {
            None
        };
        for (index, field) in shape
            .fields
            .iter()
            .enumerate()
            .skip(usize::from(shape.tagged))
        {
            let member = backend::AggregateMemberId {
                source,
                range: source.range,
                ordinal: u32::try_from(index)
                    .map_err(|_| LowerError::InvalidInput("too many aggregate members"))?,
            };
            let ty = self.ty(field.ty)?;
            let initialization = if field.explicit_no_init {
                backend::FieldInitialization::ExplicitNoInit
            } else {
                Self::field_initialization(field.default)
            };
            if let Some(reflection) = field.embedded() {
                self.embedded_members.insert(member, reflection);
            }
            let union_tag = field
                .union_case
                .map(|value| self.constant(value))
                .transpose()?;
            if issued {
                continue;
            }
            let placement = match &field.placement {
                jai_check::FieldPlacement::Absent => backend::AggregateMemberPlacement::Absent,
                jai_check::FieldPlacement::Path {
                    owner,
                    members,
                    overlay,
                } => backend::AggregateMemberPlacement::ResolvedSemantic {
                    path: backend::AggregateMemberPath {
                        owner: *owner,
                        members: members.to_vec(),
                    },
                    overlay: *overlay,
                },
                jai_check::FieldPlacement::OverlayPrevious => {
                    let owner = member
                        .ordinal
                        .checked_sub(1)
                        .ok_or(LowerError::InvalidInput("overlay has no previous member"))?;
                    backend::AggregateMemberPlacement::ResolvedSemantic {
                        path: backend::AggregateMemberPath::direct(owner),
                        overlay: true,
                    }
                },
            };
            let payload = backend::ResolvedField {
                ty,
                initialization,
                union_tag,
                layout: backend::AggregateMemberLayout {
                    alignment: field.alignment,
                    placement,
                },
                exposure: member_exposure(field.as_conversion, field.using),
            };
            let mut member = backend::AggregateMemberRecord::compiler_owned(
                member,
                field.name.as_str().into(),
                payload,
            );
            member.notes = field.notes.to_vec();
            fields
                .push(
                    associated::field_order(member.identity.ordinal),
                    backend::AggregateBodyMemberRecord::ConcreteField(member),
                )
                .map_err(|_| LowerError::InvalidInput("invalid checked aggregate members"))?;
        }
        let extensions = if self.inputs.facts.abi_type(AbiType::Context) == Some(shape.ty) {
            self.inputs.facts.context_extensions()
        } else {
            &[]
        };
        for (index, field) in extensions.iter().enumerate() {
            let ordinal = u32::try_from(shape.fields.len() + index)
                .map_err(|_| LowerError::InvalidInput("too many Context fields"))?;
            let member = backend::AggregateMemberId {
                source,
                range: source.range,
                ordinal,
            };
            let ty = self.ty(field.ty)?;
            // Context itself is always reissued when its shape grows.
            let initialization = Self::field_initialization(field.default);
            if issued {
                continue;
            }
            fields
                .push(
                    associated::field_order(ordinal),
                    backend::AggregateBodyMemberRecord::ConcreteField(
                        backend::AggregateMemberRecord::compiler_owned(
                            member,
                            field.name.as_str().into(),
                            backend::ResolvedField {
                                ty,
                                initialization,
                                union_tag: None,
                                layout: backend::AggregateMemberLayout {
                                    alignment: Some(field.storage.align),
                                    placement: backend::AggregateMemberPlacement::Absent,
                                },
                                exposure: backend::AggregateMemberExposure::Direct,
                            },
                        ),
                    ),
                )
                .map_err(|_| LowerError::InvalidInput("invalid checked Context field"))?;
        }
        let nested_flag_type = crate::type_info::NESTED_FLAG_SCHEMAS
            .into_iter()
            .find_map(|(owner, flags)| {
                (self.inputs.facts.abi_type(AbiType::Descriptor(owner)) == Some(shape.ty))
                    .then(|| self.inputs.facts.abi_type(AbiType::Descriptor(flags)))
                    .flatten()
            })
            .map(|ty| self.ty(ty))
            .transpose()?;
        if issued {
            return Ok(());
        }
        let record = self
            .issuer
            .stores
            .aggregates
            .get_mut(aggregate)
            .map_err(|_| LowerError::InvalidInput("aggregate completion rejected"))?;
        publish_metadata(record, &shape.metadata);
        record.no_padding = shape.alignment.no_padding;
        record.alignment = shape.alignment.alignment;
        record.union_tag = tag;
        associated::publish(
            record,
            fields,
            source,
            shape,
            extensions.len(),
            nested_flag_type,
        )?;
        if let Some(backing) = backing {
            record.underlying = Some(backing);
            record.enum_members = backend::EnumMemberPublication::Complete(variants.finish());
        }
        record.source_complete = true;
        Ok(())
    }
}

fn publish_metadata(record: &mut backend::AggregateDef, metadata: &jai_check::AggregateMetadata) {
    use jai_check::MemberReflection;
    record.notes = metadata.notes.to_vec();
    record.specified = metadata.specified;
    record.type_info_policy = backend::TypeInfoPolicy {
        none: metadata.members == MemberReflection::Hidden,
        no_size_complaint: metadata.no_size_complaint,
        procedures_are_void_pointers: metadata.members == MemberReflection::EraseProcedures,
    };
}

fn member_exposure(as_conversion: bool, using: bool) -> backend::AggregateMemberExposure {
    match (as_conversion, using) {
        (true, true) => backend::AggregateMemberExposure::AsUsing {
            exclusions: Default::default(),
        },
        (true, false) => backend::AggregateMemberExposure::As,
        (false, true) => backend::AggregateMemberExposure::Using {
            exclusions: Default::default(),
        },
        (false, false) => backend::AggregateMemberExposure::Direct,
    }
}

fn reflected_procedure(
    sig: &jai_intern::ProcSig,
    parameters: Vec<backend::ProcedureParameter>,
    returns: Vec<backend::TypeId>,
    variadic_parameter: Option<usize>,
) -> backend::Type {
    backend::Type::Procedure {
        calling_convention: if sig.flags.contains(ProcFlags::C_CALL) {
            backend::CallingConvention::C
        } else {
            backend::CallingConvention::Jai
        },
        context: sig.has_context(),
        parameters,
        return_names: vec![None; returns.len()],
        directives: sig.flags.directives(),
        must_returns: vec![false; returns.len()],
        returns,
        generic_parameters: Vec::new(),
        variadic_parameter,
        specialization_key: Vec::new(),
    }
}

fn parameter(ty: backend::TypeId) -> backend::ProcedureParameter {
    backend::ProcedureParameter {
        name: None,
        ty,
        default_source: None,
        using: false,
        policy: backend::ProcedureParameterPolicy::Runtime,
    }
}

fn unsupported(operation: &'static str) -> LowerError {
    LowerError::Unsupported {
        operation,
        span: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distinct_visitor_call_signatures_have_distinct_ids() {
        // Two ordinary calls in Bindings_Generator's visitor_observation
        // previously both received the truncated fingerprint 0xc992814a.
        let call = |first, second| backend::ExecutableSignature {
            parameters: vec![backend::TypeId(first), backend::TypeId(second)],
            returns: Vec::new(),
            calling_convention: backend::ExecutableCallingConvention::Jai,
            context_type: Some(backend::TypeId(0x8000_00FB)),
            variadic: false,
            compile_time_only: false,
        };
        let a = call(0x8000_03FC, 0x8000_0109);
        let b = call(0x8000_03FD, 0x8000_03FA);
        let mut signatures = Signatures::default();
        let first = signatures.intern(a.clone()).unwrap();
        let second = signatures.intern(b.clone()).unwrap();
        assert_ne!(first, second);
        assert_eq!(signatures.get(first), &a);
        assert_eq!(signatures.get(second), &b);
        assert_eq!(signatures.intern(a).unwrap(), first);
    }
}
