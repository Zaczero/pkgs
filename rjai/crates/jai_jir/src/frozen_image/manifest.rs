//! The demand manifest: the exact semantic IDs an executable product may
//! reach, and the closure walk that derives it from functions and typed roots.

use std::borrow::Borrow;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use jai_codetree::{CodeGraphImage, CodeNodeId, CodeTreeVersion};
use jai_semantic_model::{
    AggregateArgument, AggregateId, AggregateKind, ConstId, ConstantExpression,
    ConstantExpressionKind, ConstantValue, MetadataOwnerId, TargetSpec, Type, TypeId, TypeInfoData,
    TypeInfoGraph, TypeInfoId, TypeInfoRead,
};

use super::FrozenSemanticImageError;
use crate::demand::{InstructionLayout, function_direct_types, instruction_layout_demand};
use crate::type_info_demand::requires_source_layout;
use crate::{DebugVariableBinding, Function};

pub(super) trait DemandRecords {
    fn owner_id(&self) -> jai_semantic_model::SemanticStoreOwnerId;
    fn type_record(&self, id: TypeId) -> Option<Arc<Type>>;
    fn constant_record(&self, id: ConstId) -> Option<Arc<ConstantValue>>;
    fn aggregate_record(&self, id: AggregateId) -> Option<Arc<jai_semantic_model::AggregateDef>>;
    fn nominal_aggregate_arity(
        &self,
        id: AggregateId,
    ) -> Option<jai_semantic_model::AggregateArity>;
    fn nominal_aggregate_kind(&self, id: AggregateId) -> Option<AggregateKind>;
    /// Select immutable value records without demanding aggregate contents.
    fn nominal_values(
        &self,
        ty: TypeId,
    ) -> Result<jai_semantic_model::SemanticInputReceipt, FrozenSemanticImageError>;
    fn find_canonical_aggregate(&self, kind: AggregateKind, name: &str) -> Option<AggregateId>;
    fn find_type(&self, ty: &Type) -> Option<TypeId>;
    fn any_representation_type(&self) -> Result<TypeId, jai_semantic_model::DescriptorRecordError>;
    /// Declaration-admitted canonical Compiler records, never name matches.
    fn compiler_code_records(&self) -> Vec<Arc<jai_semantic_model::AggregateDef>>;

    fn declared_struct_type(&self, name: &str) -> Option<TypeId> {
        let definition = self.find_canonical_aggregate(AggregateKind::Struct, name)?;
        self.find_type(&Type::Aggregate {
            definition,
            arguments: Vec::new(),
        })
    }
}

impl DemandRecords for jai_semantic_model::SemanticRecords<'_> {
    fn compiler_code_records(&self) -> Vec<Arc<jai_semantic_model::AggregateDef>> {
        self.aggregate_records()
            .into_iter()
            .filter(|record| record.code_node_base || record.code_node_kind.is_some())
            .collect()
    }
    fn owner_id(&self) -> jai_semantic_model::SemanticStoreOwnerId {
        self.owner_id()
    }
    fn type_record(&self, id: TypeId) -> Option<Arc<Type>> {
        self.type_record(id)
    }
    fn constant_record(&self, id: ConstId) -> Option<Arc<ConstantValue>> {
        self.constant_record(id)
    }
    fn aggregate_record(&self, id: AggregateId) -> Option<Arc<jai_semantic_model::AggregateDef>> {
        self.aggregate_record(id)
    }
    fn nominal_aggregate_arity(
        &self,
        id: AggregateId,
    ) -> Option<jai_semantic_model::AggregateArity> {
        self.nominal_aggregate_arity(id)
    }
    fn nominal_aggregate_kind(&self, id: AggregateId) -> Option<AggregateKind> {
        self.aggregate_identity(id).map(|(key, _)| key.kind)
    }
    fn nominal_values(
        &self,
        ty: TypeId,
    ) -> Result<jai_semantic_model::SemanticInputReceipt, FrozenSemanticImageError> {
        self.selected_values([ty], [])
            .map_err(|error| FrozenSemanticImageError::NominalTypeInput { ty, error })
    }
    fn find_canonical_aggregate(&self, kind: AggregateKind, name: &str) -> Option<AggregateId> {
        self.find_canonical_aggregate(kind, name)
    }
    fn find_type(&self, ty: &Type) -> Option<TypeId> {
        self.find_type(ty)
    }
    fn any_representation_type(&self) -> Result<TypeId, jai_semantic_model::DescriptorRecordError> {
        jai_semantic_model::any_representation_type_records(self)
    }
}

impl DemandRecords for jai_semantic_model::SemanticImageRecords<'_> {
    fn compiler_code_records(&self) -> Vec<Arc<jai_semantic_model::AggregateDef>> {
        self.compiler_code_records()
    }
    fn owner_id(&self) -> jai_semantic_model::SemanticStoreOwnerId {
        self.owner_id()
    }
    fn type_record(&self, id: TypeId) -> Option<Arc<Type>> {
        self.type_record(id)
    }
    fn constant_record(&self, id: ConstId) -> Option<Arc<ConstantValue>> {
        self.constant_record(id)
    }
    fn aggregate_record(&self, id: AggregateId) -> Option<Arc<jai_semantic_model::AggregateDef>> {
        self.aggregate_record(id)
    }
    fn nominal_aggregate_arity(
        &self,
        id: AggregateId,
    ) -> Option<jai_semantic_model::AggregateArity> {
        self.nominal_aggregate_record(id)
            .map(|record| record.arity())
    }
    fn nominal_aggregate_kind(&self, id: AggregateId) -> Option<AggregateKind> {
        self.aggregate_identity(id).map(|(key, _)| key.kind)
    }
    fn nominal_values(
        &self,
        ty: TypeId,
    ) -> Result<jai_semantic_model::SemanticInputReceipt, FrozenSemanticImageError> {
        self.selected_values([ty], [])
            .map_err(|error| FrozenSemanticImageError::NominalTypeInput { ty, error })
    }
    fn find_canonical_aggregate(&self, kind: AggregateKind, name: &str) -> Option<AggregateId> {
        self.find_canonical_aggregate(kind, name)
    }
    fn find_type(&self, ty: &Type) -> Option<TypeId> {
        self.find_type(ty)
    }
    fn any_representation_type(&self) -> Result<TypeId, jai_semantic_model::DescriptorRecordError> {
        jai_semantic_model::any_representation_type_image(self)
    }
}

pub(super) type CodeGraphResolver<'a> = dyn Fn(MetadataOwnerId, CodeTreeVersion) -> Result<Arc<CodeGraphImage>, FrozenSemanticImageError>
    + 'a;

/// The exact semantic IDs needed by one executable product.
///
/// The sets are derived from the functions and typed product roots passed to
/// the image builder. They are intentionally separate from the backing stores:
/// an ID present in a copied store is not executable authority unless it is in
/// this manifest.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SemanticDemandManifest {
    pub(super) types: BTreeSet<TypeId>,
    pub(super) constants: BTreeSet<ConstId>,
    pub(super) aggregates: BTreeSet<AggregateId>,
    /// Aggregate contents reached by data, rather than a nested type declaration.
    pub(super) concrete_aggregates: BTreeSet<AggregateId>,
    pub(super) type_infos: BTreeSet<(MetadataOwnerId, TypeInfoId)>,
    descriptor_layouts: BTreeMap<&'static str, TypeId>,
    code_layout_types: BTreeSet<TypeId>,
    pub(super) published_type_infos: BTreeSet<TypeInfoId>,
    pub(super) code_revisions: BTreeSet<(MetadataOwnerId, CodeTreeVersion)>,
}

impl SemanticDemandManifest {
    pub fn types(&self) -> &BTreeSet<TypeId> {
        &self.types
    }

    pub fn constants(&self) -> &BTreeSet<ConstId> {
        &self.constants
    }

    pub fn aggregates(&self) -> &BTreeSet<AggregateId> {
        &self.aggregates
    }

    /// Aggregates whose layout, members, or values the product actually consumes.
    /// Other retained aggregate IDs provide nominal identity only.
    pub fn concrete_aggregates(&self) -> &BTreeSet<AggregateId> {
        &self.concrete_aggregates
    }

    pub fn type_infos(&self) -> &BTreeSet<(MetadataOwnerId, TypeInfoId)> {
        &self.type_infos
    }

    pub fn published_type_infos(&self) -> &BTreeSet<TypeInfoId> {
        &self.published_type_infos
    }

    pub fn code_revisions(&self) -> &BTreeSet<(MetadataOwnerId, CodeTreeVersion)> {
        &self.code_revisions
    }

    /// Exact layout selected for the descriptor family in this image.
    pub fn descriptor_layout(&self, name: &str) -> Option<TypeId> {
        self.descriptor_layouts.get(name).copied()
    }

    /// Concrete Compiler node types selected for physical Code operations.
    pub fn code_layout_types(&self) -> &BTreeSet<TypeId> {
        &self.code_layout_types
    }

    pub fn contains_type(&self, id: TypeId) -> bool {
        self.types.contains(&id)
    }

    pub fn contains_constant(&self, id: ConstId) -> bool {
        self.constants.contains(&id)
    }

    pub fn contains_aggregate(&self, id: AggregateId) -> bool {
        self.aggregates.contains(&id)
    }

    pub fn contains_type_info(&self, owner: MetadataOwnerId, id: TypeInfoId) -> bool {
        self.type_infos.contains(&(owner, id))
    }

    pub fn contains_published_type_info(&self, id: TypeInfoId) -> bool {
        self.published_type_infos.contains(&id)
    }

    pub fn contains_code_revision(&self, owner: MetadataOwnerId, version: CodeTreeVersion) -> bool {
        self.code_revisions.contains(&(owner, version))
    }
}

/// Typed roots owned by an executable product in addition to its functions.
///
/// These are direct product inputs, not a transitive manifest. The image
/// builder derives every nested type, aggregate, constant, and metadata record
/// from them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FrozenSemanticRoots {
    types: BTreeSet<TypeId>,
    layout_types: BTreeSet<TypeId>,
    type_reservations: BTreeSet<TypeId>,
    reservation_layouts: BTreeSet<(&'static str, TypeId)>,
    constants: BTreeSet<ConstId>,
    native_constants: BTreeSet<ConstId>,
    native_callable_signatures: BTreeSet<TypeId>,
    pub(super) native_functions: bool,
    type_infos: BTreeSet<(MetadataOwnerId, TypeInfoId)>,
    code_revisions: BTreeSet<(MetadataOwnerId, CodeTreeVersion)>,
    published_type_info_graphs: Vec<jai_semantic_model::PublishedTypeInfoGraph>,
    type_info_generation_inputs: jai_semantic_model::TypeInfoGenerationInputs,
}

impl FrozenSemanticRoots {
    pub fn from_type_ids(types: impl IntoIterator<Item = TypeId>) -> Self {
        Self {
            types: types.into_iter().collect(),
            ..Self::default()
        }
    }

    pub fn from_data_image(image: &jai_semantic_model::DataImage) -> Self {
        Self::from_type_ids(image.roots.iter().map(|root| root.ty)).with_native_callable_signatures(
            image
                .relocations
                .iter()
                .filter_map(|relocation| relocation.callable_signature),
        )
    }

    pub fn new(
        types: impl IntoIterator<Item = TypeId>,
        constants: impl IntoIterator<Item = ConstId>,
        type_infos: impl IntoIterator<Item = (MetadataOwnerId, TypeInfoId)>,
        code_revisions: impl IntoIterator<Item = (MetadataOwnerId, CodeTreeVersion)>,
    ) -> Self {
        Self {
            types: types.into_iter().collect(),
            layout_types: BTreeSet::new(),
            type_reservations: BTreeSet::new(),
            reservation_layouts: BTreeSet::new(),
            constants: constants.into_iter().collect(),
            native_constants: BTreeSet::new(),
            native_callable_signatures: BTreeSet::new(),
            native_functions: false,
            type_infos: type_infos.into_iter().collect(),
            code_revisions: code_revisions.into_iter().collect(),
            published_type_info_graphs: Vec::new(),
            type_info_generation_inputs: jai_semantic_model::TypeInfoGenerationInputs::default(),
        }
    }

    /// The runtime bodies supplied with these roots will be emitted for the target.
    pub fn with_native_functions(mut self) -> Self {
        self.native_functions = true;
        self
    }

    /// Admit constants whose payloads will be encoded into target data.
    /// Unlike ordinary roots, these require ready descriptors for Type leaves.
    pub fn with_native_constants(mut self, constants: impl IntoIterator<Item = ConstId>) -> Self {
        for id in constants {
            self.constants.insert(id);
            self.native_constants.insert(id);
        }
        self
    }

    /// Retain the ABI of an actual callable emitted in target data. An external
    /// symbol needs an ABI declaration even if no body in the image calls it.
    /// A slot that merely has procedure type is not such a relocation.
    pub fn with_native_callable_signatures(
        mut self,
        signatures: impl IntoIterator<Item = TypeId>,
    ) -> Self {
        self.native_callable_signatures.extend(signatures);
        self
    }

    /// Retain record layouts used to encode host replies. These types are
    /// available to the VM for layout, but are not values in the executable.
    pub fn with_layout_types(mut self, types: impl IntoIterator<Item = TypeId>) -> Self {
        self.layout_types.extend(types);
        self
    }

    /// Type values whose bytes will be created, not copied from existing storage.
    pub fn with_type_reservations(mut self, types: impl IntoIterator<Item = TypeId>) -> Self {
        self.type_reservations.extend(types);
        self
    }

    /// Supply exact descriptor types admitted by the source ABI owner.
    /// Qualification checks the canonical declaration key in the retained image.
    pub fn with_reservation_layouts(
        mut self,
        types: impl IntoIterator<Item = (&'static str, TypeId)>,
    ) -> Self {
        self.reservation_layouts.extend(types);
        self
    }

    /// Denoted types requiring newly produced Type storage.
    pub fn type_reservations(&self) -> &BTreeSet<TypeId> {
        &self.type_reservations
    }

    pub fn with_published_type_info_graphs(
        mut self,
        graphs: impl IntoIterator<Item = jai_semantic_model::PublishedTypeInfoGraph>,
    ) -> Self {
        self.published_type_info_graphs.extend(graphs);
        self
    }

    pub fn with_type_info_generation_inputs(
        mut self,
        inputs: jai_semantic_model::TypeInfoGenerationInputs,
    ) -> Result<Self, jai_semantic_model::TypeInfoError> {
        self.type_info_generation_inputs.merge(inputs)?;
        Ok(self)
    }

    pub fn type_info_generation_inputs(&self) -> &jai_semantic_model::TypeInfoGenerationInputs {
        &self.type_info_generation_inputs
    }

    pub fn merge(&mut self, other: Self) -> Result<(), jai_semantic_model::TypeInfoError> {
        self.types.extend(other.types);
        self.layout_types.extend(other.layout_types);
        self.type_reservations.extend(other.type_reservations);
        self.reservation_layouts.extend(other.reservation_layouts);
        self.constants.extend(other.constants);
        self.native_constants.extend(other.native_constants);
        self.native_callable_signatures
            .extend(other.native_callable_signatures);
        self.native_functions |= other.native_functions;
        self.type_infos.extend(other.type_infos);
        self.code_revisions.extend(other.code_revisions);
        self.published_type_info_graphs
            .extend(other.published_type_info_graphs);
        self.type_info_generation_inputs
            .merge(other.type_info_generation_inputs)
    }

    /// Merge executable roots while rebinding inherited Type_Info consumer
    /// receipts to the receiving construction. All other root identities retain
    /// the ordinary strict merge rules.
    pub fn merge_for_receiving(
        &mut self,
        mut other: Self,
        receiving: &jai_semantic_model::SemanticConstruction<'_>,
    ) -> Result<(), jai_semantic_model::TypeInfoError> {
        let mut merged = self.clone();
        let previous = std::mem::take(&mut merged.type_info_generation_inputs);
        let incoming = std::mem::take(&mut other.type_info_generation_inputs);
        merged.merge(other)?;
        merged.type_info_generation_inputs =
            jai_semantic_model::TypeInfoGenerationInputs::merge_for_receiving(
                [previous, incoming],
                receiving,
            )?;
        *self = merged;
        Ok(())
    }

    pub fn type_ids(&self) -> &BTreeSet<TypeId> {
        &self.types
    }

    pub fn constant_ids(&self) -> &BTreeSet<ConstId> {
        &self.constants
    }

    pub fn type_info_ids(&self) -> &BTreeSet<(MetadataOwnerId, TypeInfoId)> {
        &self.type_infos
    }

    pub fn code_revisions(&self) -> &BTreeSet<(MetadataOwnerId, CodeTreeVersion)> {
        &self.code_revisions
    }

    pub fn is_empty(&self) -> bool {
        !self.native_functions
            && self.types.is_empty()
            && self.layout_types.is_empty()
            && self.type_reservations.is_empty()
            && self.reservation_layouts.is_empty()
            && self.constants.is_empty()
            && self.native_callable_signatures.is_empty()
            && self.type_infos.is_empty()
            && self.published_type_info_graphs.is_empty()
            && self.code_revisions.is_empty()
    }
}

pub(super) struct DemandBuilder<'a, R: DemandRecords + ?Sized> {
    records: &'a R,
    target: TargetSpec,
    execution_owner: MetadataOwnerId,
    type_infos: &'a BTreeMap<MetadataOwnerId, TypeInfoGraph>,
    code_graph_resolver: &'a CodeGraphResolver<'a>,
    code_graphs: BTreeMap<(MetadataOwnerId, CodeTreeVersion), Arc<CodeGraphImage>>,
    demand: SemanticDemandManifest,
    type_queue: VecDeque<(TypeId, bool)>,
    constant_queue: VecDeque<(ConstId, bool)>,
    native_constant_queue: VecDeque<ConstId>,
    type_reservations: BTreeSet<TypeId>,
    reservation_layouts: BTreeSet<(&'static str, TypeId)>,
    info_queue: VecDeque<(MetadataOwnerId, TypeInfoId, bool)>,
    published_info_queue: VecDeque<TypeInfoId>,
    code_queue: VecDeque<(MetadataOwnerId, CodeTreeVersion)>,
    visited_types: BTreeSet<(TypeId, bool)>,
    /// Source IDs can be retained by metadata before their nominal closure is walked.
    visited_nominal_types: BTreeSet<TypeId>,
    visited_aggregates: BTreeSet<(AggregateId, bool)>,
    /// A public Code node may point at any canonical node kind. Each layout
    /// closure is demanded once for metadata/runtime reach, not per member.
    code_layout_demands: BTreeSet<bool>,
    visited_constants: BTreeSet<(ConstId, bool)>,
    visited_native_constants: BTreeSet<ConstId>,
    visited_native_callable_signatures: BTreeSet<TypeId>,
    visited_type_infos: BTreeSet<(MetadataOwnerId, TypeInfoId, bool)>,
    visited_published_type_infos: BTreeSet<TypeInfoId>,
    visited_published_constants: BTreeSet<ConstId>,
    published_type_infos: BTreeMap<TypeInfoId, Arc<jai_semantic_model::PublishedTypeInfoGraph>>,
    root_published_type_info_graphs: Vec<jai_semantic_model::PublishedTypeInfoGraph>,
}

pub(super) struct BuiltDemand {
    pub(super) manifest: SemanticDemandManifest,
    pub(super) code_graphs: BTreeMap<(MetadataOwnerId, CodeTreeVersion), Arc<CodeGraphImage>>,
    pub(super) published_type_infos:
        BTreeMap<TypeInfoId, Arc<jai_semantic_model::PublishedTypeInfoGraph>>,
}

impl<'a, R: DemandRecords + ?Sized> DemandBuilder<'a, R> {
    pub(super) fn new<I>(
        records: &'a R,
        target: TargetSpec,
        execution_owner: MetadataOwnerId,
        type_infos: &'a BTreeMap<MetadataOwnerId, TypeInfoGraph>,
        code_graph_resolver: &'a CodeGraphResolver<'a>,
        roots: &'a FrozenSemanticRoots,
        functions: I,
        mut uses: Option<&mut super::FrozenLayoutUses>,
    ) -> Result<Self, FrozenSemanticImageError>
    where
        I: IntoIterator,
        I::Item: Borrow<Function>,
    {
        let mut type_queue = VecDeque::new();
        let mut constant_queue = VecDeque::new();
        let mut native_constant_queue = VecDeque::from_iter(roots.native_constants.iter().copied());
        let mut info_queue = VecDeque::new();
        let published_info_queue = VecDeque::new();
        let published_type_infos = BTreeMap::new();
        type_queue.extend(roots.types.iter().copied().map(|id| (id, true)));
        type_queue.extend(roots.layout_types.iter().copied().map(|id| (id, false)));
        constant_queue.extend(roots.constants.iter().copied().map(|id| (id, true)));
        info_queue.extend(
            roots
                .type_infos
                .iter()
                .copied()
                .map(|(owner, id)| (owner, id, true)),
        );
        let code_queue = roots.code_revisions.iter().copied().collect();
        let mut primitive_code_layouts = BTreeMap::new();
        for function in functions {
            let function = function.borrow();
            let runtime = function.flags.runtime;
            let emit = roots.native_functions && runtime;
            type_queue.extend(
                function_direct_types(function)
                    .into_iter()
                    .map(|id| (id, runtime)),
            );
            type_queue.extend(function.blocks.iter().flat_map(|block| {
                block
                    .parameters
                    .iter()
                    .map(|parameter| (parameter.ty, runtime))
            }));
            for instruction in &function.instructions {
                let layout =
                    instruction_layout_demand(function, instruction, |ty| records.type_record(ty))
                        .map_err(|error| match error {
                            jai_semantic_model::SemanticInputError::MissingType(ty) => {
                                FrozenSemanticImageError::MissingType(ty)
                            },
                            other => FrozenSemanticImageError::ExecutableRecordConflict(other),
                        })?;
                match layout {
                    InstructionLayout::None => {},
                    InstructionLayout::Concrete(ty) => {
                        type_queue.push_back((ty, runtime));
                        if let Some(uses) = &mut uses {
                            uses.types.push(ty);
                        }
                    },
                    InstructionLayout::CanonicalCode(ty) => {
                        primitive_code_layouts.entry(runtime).or_insert(ty);
                    },
                }
            }
            if let Some(uses) = &mut uses {
                uses.ends.push(uses.types.len());
            }
            for place in &function.places {
                for projection in &place.projections {
                    match projection {
                        super::Projection::Member { ty, .. } => {
                            type_queue.push_back((*ty, runtime));
                        },
                        super::Projection::Tag { ty, .. }
                        | super::Projection::Index { ty, .. }
                        | super::Projection::Dereference { ty } => {
                            type_queue.push_back((*ty, runtime))
                        },
                    }
                }
            }
            constant_queue.extend(function.constants.iter().copied().map(|id| (id, runtime)));
            for variable in &function.debug_variables {
                match variable.binding {
                    DebugVariableBinding::Storage { .. } => {},
                    DebugVariableBinding::Constant { constant } => {
                        type_queue.push_back((variable.ty, false));
                        constant_queue.push_back((constant, false));
                    },
                }
            }
            for instruction in &function.instructions {
                if let super::InstructionKind::Cast { value, to, kind } = instruction.kind {
                    let to_any = matches!(
                        records.type_record(to).as_deref(),
                        Some(Type::Primitive(jai_semantic_model::PrimitiveType::Any))
                    );
                    if let Some(descriptor) = kind.any_descriptor() {
                        let refusal = || FrozenSemanticImageError::InvalidBoxDescriptor {
                            descriptor,
                            instruction: instruction.id,
                        };
                        let input = function
                            .values
                            .get(value.0 as usize)
                            .ok_or_else(refusal)?
                            .ty;
                        let ty = records.type_record(input).ok_or_else(refusal)?;
                        let payload = kind.any_payload_type(input, &ty).ok_or_else(refusal)?;
                        let constant = records.constant_record(descriptor).ok_or_else(refusal)?;
                        let ConstantValue::TypeInfo { owner, id } = *constant else {
                            return Err(refusal());
                        };
                        let info = type_infos
                            .get(&owner)
                            .and_then(|store| store.get(id))
                            .ok_or_else(refusal)?;
                        if !to_any
                            || payload == to
                            || info.source.ty.owner() != records.owner_id()
                            || info.source.ty.type_id() != payload
                            || info.source.target != target
                        {
                            return Err(refusal());
                        }
                        constant_queue.push_back((descriptor, runtime));
                        if emit {
                            native_constant_queue.push_back(descriptor);
                        }
                    } else if to_any
                        && !matches!(
                            kind,
                            crate::CastKind::Reinterpret | crate::CastKind::Distinct
                        )
                        && function
                            .values
                            .get(value.0 as usize)
                            .is_some_and(|v| v.ty != to)
                    {
                        return Err(FrozenSemanticImageError::MissingBoxDescriptor(
                            instruction.id,
                        ));
                    }
                }
                if let super::InstructionKind::Constant { constant }
                | super::InstructionKind::CompileTime(
                    crate::CompileTimeOp::CompilerGetTypeTable {
                        current: constant, ..
                    },
                ) = instruction.kind
                {
                    constant_queue.push_back((constant, runtime));
                    if emit {
                        native_constant_queue.push_back(constant);
                    }
                }
            }
            for place in &function.places {
                for projection in &place.projections {
                    if let super::Projection::Member {
                        union_tag: Some(constant),
                        ..
                    } = projection
                    {
                        constant_queue.push_back((*constant, runtime));
                    }
                }
            }
        }
        let mut builder = Self {
            records,
            target,
            execution_owner,
            type_infos,
            code_graph_resolver,
            code_graphs: BTreeMap::new(),
            demand: SemanticDemandManifest::default(),
            type_queue,
            constant_queue,
            native_constant_queue,
            type_reservations: roots.type_reservations.clone(),
            reservation_layouts: roots.reservation_layouts.clone(),
            info_queue,
            published_info_queue,
            code_queue,
            visited_types: BTreeSet::new(),
            visited_nominal_types: BTreeSet::new(),
            visited_aggregates: BTreeSet::new(),
            code_layout_demands: BTreeSet::new(),
            visited_constants: BTreeSet::new(),
            visited_native_constants: BTreeSet::new(),
            visited_native_callable_signatures: BTreeSet::new(),
            visited_type_infos: BTreeSet::new(),
            visited_published_type_infos: BTreeSet::new(),
            visited_published_constants: BTreeSet::new(),
            published_type_infos,
            root_published_type_info_graphs: roots.published_type_info_graphs.clone(),
        };
        for &(name, layout) in &roots.reservation_layouts {
            if roots.layout_types.contains(&layout)
                && (!builder.valid_descriptor_layout(name, layout)
                    || builder
                        .demand
                        .descriptor_layouts
                        .insert(name, layout)
                        .is_some())
            {
                return Err(FrozenSemanticImageError::DescriptorRecord {
                    ty: layout,
                    error: jai_semantic_model::DescriptorRecordError::MissingHeader(name),
                });
            }
        }
        for (runtime, ty) in primitive_code_layouts {
            builder.select_code_layouts(runtime, Some(ty))?;
        }
        for &ty in &roots.native_callable_signatures {
            builder.visit_native_callable_signature(ty)?;
        }
        Ok(builder)
    }

    pub(super) fn with_available_published_type_info_graphs(
        mut self,
        graphs: impl IntoIterator<Item = Arc<jai_semantic_model::PublishedTypeInfoGraph>>,
    ) -> Result<Self, FrozenSemanticImageError> {
        for graph in graphs {
            self.include_published_type_info_graph(graph, false)?;
        }
        Ok(self)
    }

    pub(super) fn build(mut self) -> Result<BuiltDemand, FrozenSemanticImageError> {
        for graph in std::mem::take(&mut self.root_published_type_info_graphs) {
            self.retain_published_type_info_graph(graph)?;
        }
        for ty in std::mem::take(&mut self.type_reservations) {
            self.visit_type_reservation(ty, false)?;
        }
        loop {
            let mut progressed = false;
            while let Some((type_id, runtime)) = self.type_queue.pop_front() {
                progressed = true;
                self.visit_type(type_id, runtime)?;
            }
            while let Some((constant, runtime)) = self.constant_queue.pop_front() {
                progressed = true;
                self.visit_constant(constant, runtime)?;
            }
            while let Some(constant) = self.native_constant_queue.pop_front() {
                progressed = true;
                self.visit_native_constant(constant)?;
            }
            while let Some((owner, id, runtime)) = self.info_queue.pop_front() {
                progressed = true;
                self.visit_type_info(owner, id, runtime)?;
            }
            while let Some(id) = self.published_info_queue.pop_front() {
                progressed = true;
                self.visit_published_type_info(id)?;
            }
            while let Some((owner, version)) = self.code_queue.pop_front() {
                progressed = true;
                self.visit_code(owner, version, None, None, true)?;
            }
            if !progressed {
                break;
            }
        }
        Ok(BuiltDemand {
            manifest: self.demand,
            code_graphs: self.code_graphs,
            published_type_infos: self.published_type_infos,
        })
    }

    fn visit_type(&mut self, id: TypeId, runtime: bool) -> Result<(), FrozenSemanticImageError> {
        if !self.visited_types.insert((id, runtime)) {
            return Ok(());
        }
        self.demand.types.insert(id);
        let ty = self
            .records
            .type_record(id)
            .ok_or(FrozenSemanticImageError::MissingType(id))?;
        match ty.as_ref() {
            Type::Pointer { pointee, .. } => self.visit_nominal_type(*pointee)?,
            Type::Distinct {
                underlying: pointee,
                ..
            }
            | Type::FixedArray {
                element: pointee, ..
            }
            | Type::ArrayView { element: pointee }
            | Type::ResizableArray { element: pointee } => {
                self.type_queue.push_back((*pointee, runtime))
            },
            Type::FixedArraySymbolic {
                element, extent, ..
            } => {
                self.type_queue.push_back((*element, runtime));
                self.visit_constant_expression(extent, runtime);
            },
            // Storing a procedure stores a pointer-sized value, not any of its
            // parameters or results. Executable signatures root their ABI
            // types separately (including for indirect calls); so do native
            // callable relocations and explicit reflection operations.
            Type::Procedure { .. } => self.visit_nominal_type(id)?,
            Type::Aggregate {
                definition,
                arguments,
            } => {
                self.visit_aggregate(*definition, runtime)?;
                for argument in arguments {
                    self.type_queue
                        .extend(argument.local_types().map(|ty| (ty, runtime)));
                    if let AggregateArgument::Value(value) = argument {
                        self.constant_queue
                            .extend(value.constant().map(|constant| (constant, runtime)));
                    } else if let AggregateArgument::Constant(value) = argument {
                        self.visit_constant_value(value, runtime)?;
                    }
                }
            },
            Type::Error
            | Type::Null
            | Type::RecursiveAlias { .. }
            | Type::Parameter { .. }
            | Type::Unknown { .. }
            | Type::DependentMember(_)
            | Type::UntypedInteger
            | Type::UntypedFloat
            | Type::Primitive(_) => {
                if matches!(
                    ty.as_ref(),
                    Type::Primitive(jai_semantic_model::PrimitiveType::Any)
                ) {
                    let representation =
                        self.records.any_representation_type().map_err(|error| {
                            FrozenSemanticImageError::DescriptorRecord { ty: id, error }
                        })?;
                    self.type_queue.push_back((representation, runtime));
                }
            },
        }
        Ok(())
    }

    /// Select physical Compiler declarations once per reach mode. A primitive
    /// node has no aggregate identity of its own and needs a base in this image.
    fn select_code_layouts(
        &mut self,
        runtime: bool,
        primitive: Option<TypeId>,
    ) -> Result<(), FrozenSemanticImageError> {
        if !self.code_layout_demands.insert(runtime) {
            return Ok(());
        }
        let records = self.records.compiler_code_records();
        if let Some(ty) = primitive
            && !records.iter().any(|record| record.code_node_base)
        {
            return Err(FrozenSemanticImageError::DescriptorRecord {
                ty,
                error: jai_semantic_model::DescriptorRecordError::MissingHeader("Code_Node"),
            });
        }
        for record in records {
            let ty = self
                .records
                .find_type(&Type::Aggregate {
                    definition: record.id,
                    arguments: Vec::new(),
                })
                .ok_or(FrozenSemanticImageError::MissingAggregate(record.id))?;
            self.demand.code_layout_types.insert(ty);
            self.type_queue.push_back((ty, runtime));
        }
        Ok(())
    }

    fn visit_aggregate(
        &mut self,
        id: AggregateId,
        runtime: bool,
    ) -> Result<(), FrozenSemanticImageError> {
        if !self.visited_aggregates.insert((id, runtime)) {
            return Ok(());
        }
        self.demand.aggregates.insert(id);
        self.demand.concrete_aggregates.insert(id);
        let aggregate = self
            .records
            .aggregate_record(id)
            .ok_or(FrozenSemanticImageError::MissingAggregate(id))?;
        if aggregate.code_node_base || aggregate.code_node_kind.is_some() {
            self.select_code_layouts(runtime, None)?;
        }
        let enum_members = if matches!(
            aggregate.key.kind,
            jai_semantic_model::AggregateKind::Enum | jai_semantic_model::AggregateKind::EnumFlags
        ) {
            Some(
                aggregate
                    .enum_members()
                    .map_err(|_| FrozenSemanticImageError::UnfinalizedEnumValues(id))?,
            )
        } else {
            None
        };
        for parameter in &aggregate.parameters {
            self.type_queue
                .extend(parameter.ty.into_iter().map(|id| (id, runtime)));
            if let Some(default) = parameter.default.resolved() {
                self.type_queue.push_back((default.ty, runtime));
                self.queue_aggregate_constant(id, default.value, runtime)?;
            }
        }
        self.type_queue
            .push_back_opt(aggregate.underlying.map(|id| (id, runtime)));
        if let Some(tag) = &aggregate.union_tag {
            self.type_queue.push_back((tag.ty, runtime));
            if let Some(default) = tag.default.constant() {
                self.queue_aggregate_constant(id, default, runtime)?;
            }
        }
        if matches!(
            aggregate.key.kind,
            jai_semantic_model::AggregateKind::Struct | jai_semantic_model::AggregateKind::Union
        ) {
            let fields = aggregate
                .field_records()
                .map_err(|_| FrozenSemanticImageError::PendingAggregateMembers(id))?;
            for member in fields.iter() {
                let member_type = member.ty().ok_or_else(|| {
                    FrozenSemanticImageError::UnresolvedAggregateMemberType {
                        aggregate: id,
                        member: member.name().to_owned(),
                    }
                })?;
                self.type_queue.push_back((member_type, runtime));
                if let Some(default) = member.default_value() {
                    self.queue_aggregate_constant(id, default, runtime)?;
                }
                if let Some(union_tag) = member.union_tag() {
                    self.queue_aggregate_constant(id, union_tag, runtime)?;
                }
            }
        }
        let associated = aggregate
            .associated_declarations()
            .map_err(|_| FrozenSemanticImageError::PendingAggregateMembers(id))?;
        for declaration in associated {
            if let Some(ty) = declaration.payload.ty.final_type() {
                match declaration.payload.value {
                    jai_semantic_model::AggregateDeclarationValue::NonConstant => {
                        self.visit_nominal_type(ty)?;
                    },
                    jai_semantic_model::AggregateDeclarationValue::Constant(_)
                    | jai_semantic_model::AggregateDeclarationValue::AwaitingOwner
                    | jai_semantic_model::AggregateDeclarationValue::OwnedConstant => {
                        self.type_queue.push_back((ty, runtime));
                    },
                }
            }
            if let jai_semantic_model::AggregateDeclarationValue::Constant(value) =
                declaration.payload.value
            {
                self.queue_aggregate_constant(id, value, runtime)?;
            }
        }
        if let Some(enum_members) = enum_members {
            for member in enum_members.members() {
                self.queue_aggregate_constant(id, member.payload.value, runtime)?;
            }
        }
        Ok(())
    }

    /// Keep a nested declaration's immutable value closure and aggregate names.
    /// A later data root still visits these IDs through the ordinary work queue.
    fn visit_nominal_type(&mut self, ty: TypeId) -> Result<(), FrozenSemanticImageError> {
        if !self.visited_nominal_types.insert(ty) {
            return Ok(());
        }
        let selected = self.records.nominal_values(ty)?;
        self.demand.types.extend(selected.type_ids());
        self.demand.constants.extend(selected.constant_ids());
        for ty in selected.type_ids() {
            // The immutable value walk already closed every type it returned.
            self.visited_nominal_types.insert(ty);
            if let Some(record) = self.records.type_record(ty)
                && let Type::Aggregate { definition, .. } = record.as_ref()
            {
                if self.records.nominal_aggregate_kind(*definition).is_none() {
                    return Err(FrozenSemanticImageError::MissingAggregate(*definition));
                }
                self.demand.aggregates.insert(*definition);
            }
        }
        Ok(())
    }

    fn queue_aggregate_constant(
        &mut self,
        aggregate: AggregateId,
        constant: ConstId,
        runtime: bool,
    ) -> Result<(), FrozenSemanticImageError> {
        if self.records.constant_record(constant).is_none() {
            return Err(FrozenSemanticImageError::MissingAggregateConstant {
                aggregate,
                constant,
            });
        }
        self.constant_queue.push_back((constant, runtime));
        Ok(())
    }

    /// Only payload edges can produce a target relocation. A nominal visit
    /// to the same constant does not discharge this emission requirement.
    fn visit_native_constant(&mut self, id: ConstId) -> Result<(), FrozenSemanticImageError> {
        if !self.visited_native_constants.insert(id) {
            return Ok(());
        }
        let value = self
            .records
            .constant_record(id)
            .ok_or(FrozenSemanticImageError::MissingConstant(id))?;
        match value.as_ref() {
            ConstantValue::Type(source) => {
                let owner = self.execution_owner;
                let info = self
                    .type_infos
                    .get(&owner)
                    .and_then(|store| store.record_of(*source, &self.target))
                    .ok_or(FrozenSemanticImageError::MissingTypeInfoForType {
                        owner,
                        source_type: *source,
                    })?;
                self.info_queue.push_back((owner, info, true));
            },
            ConstantValue::Procedure { ty, .. }
            | ConstantValue::ProcedureAddress {
                callable_signature: Some(ty),
                ..
            } => self.visit_native_callable_signature(*ty)?,
            _ => {},
        }
        self.native_constant_queue.extend(value.child_constants());
        Ok(())
    }

    fn visit_native_callable_signature(
        &mut self,
        mut ty: TypeId,
    ) -> Result<(), FrozenSemanticImageError> {
        self.type_queue.push_back((ty, true));
        while self.visited_native_callable_signatures.insert(ty) {
            let record = self
                .records
                .type_record(ty)
                .ok_or(FrozenSemanticImageError::MissingType(ty))?;
            match record.as_ref() {
                Type::Distinct { underlying, .. } => ty = *underlying,
                Type::Procedure { returns, .. } => {
                    // Even an uncalled relocation needs the physical descriptor.
                    // Validation rejects malformed signatures and missing slots.
                    let find = |ty: &Type| self.records.find_type(ty);
                    if let Some((_, slots)) = record.runtime_parameters(find) {
                        self.type_queue.extend(
                            slots
                                .filter_map(|slot| slot.resolve(find))
                                .map(|ty| (ty, true)),
                        );
                    }
                    self.type_queue.extend(returns.iter().map(|ty| (*ty, true)));
                    break;
                },
                _ => break, // Relocation validation owns signature admissibility.
            }
        }
        Ok(())
    }

    fn visit_constant(
        &mut self,
        id: ConstId,
        runtime: bool,
    ) -> Result<(), FrozenSemanticImageError> {
        if !self.visited_constants.insert((id, runtime)) {
            return Ok(());
        }
        self.demand.constants.insert(id);
        let value = self
            .records
            .constant_record(id)
            .ok_or(FrozenSemanticImageError::MissingConstant(id))?;
        self.visit_constant_value(&value, runtime)
    }

    fn valid_descriptor_layout(&self, name: &str, layout: TypeId) -> bool {
        matches!(self.records.type_record(layout).as_deref(),
        Some(Type::Aggregate { definition, arguments }) if arguments.is_empty()
            && self.records.aggregate_record(*definition).is_some_and(|record| {
                record.key.kind == AggregateKind::Struct
                    && record.key.source_fingerprint == 0
                    && record.key.qualified_name == name
            }))
    }

    fn visit_type_reservation(
        &mut self,
        ty: TypeId,
        runtime: bool,
    ) -> Result<(), FrozenSemanticImageError> {
        self.visit_nominal_type(ty)?;
        let record = self
            .records
            .type_record(ty)
            .ok_or(FrozenSemanticImageError::MissingType(ty))?;
        if let Some(kind) =
            jai_semantic_model::TypeInfoKind::for_type_record(&record, |aggregate| {
                self.records.nominal_aggregate_kind(aggregate)
            })
        {
            let name = kind.record_name();
            let missing = || FrozenSemanticImageError::DescriptorRecord {
                ty,
                error: jai_semantic_model::DescriptorRecordError::MissingHeader(name),
            };
            let descriptor = if let Some(layout) = self.demand.descriptor_layout(name) {
                layout
            } else {
                let mut supplied = self
                    .reservation_layouts
                    .range((name, TypeId(0))..)
                    .take_while(|(candidate, _)| *candidate == name);
                if let Some(&(_, layout)) = supplied.next() {
                    if supplied.next().is_some() {
                        return Err(missing());
                    }
                    if !self.valid_descriptor_layout(name, layout) {
                        return Err(missing());
                    }
                    layout
                } else {
                    kind.declared_record_type(
                        |kind, name| self.records.find_canonical_aggregate(kind, name),
                        |ty| self.records.find_type(ty),
                    )
                    .ok_or_else(missing)?
                }
            };
            self.demand
                .descriptor_layouts
                .insert(kind.record_name(), descriptor);
            self.type_queue.push_back((descriptor, runtime));
        }
        Ok(())
    }

    fn visit_constant_value(
        &mut self,
        value: &ConstantValue,
        runtime: bool,
    ) -> Result<(), FrozenSemanticImageError> {
        match value {
            ConstantValue::Storage { ty, storage } => {
                self.type_queue.push_back((*ty, runtime));
                self.type_queue.extend(
                    storage
                        .pieces()
                        .iter()
                        .map(|piece| (piece.source_type(), runtime)),
                );
            },
            ConstantValue::Type(id) => {
                if runtime {
                    self.visit_type_reservation(*id, true)?;
                } else {
                    self.visit_nominal_type(*id)?;
                }
            },
            ConstantValue::Procedure { ty, callable, .. } => {
                self.type_queue.push_back((*ty, runtime));
                self.visit_callable_identity(callable, runtime);
            },
            ConstantValue::ProcedureAddress {
                ty,
                callable,
                callable_signature,
                ..
            } => {
                self.type_queue.push_back((*ty, runtime));
                self.type_queue
                    .extend(callable_signature.iter().copied().map(|id| (id, runtime)));
                self.visit_callable_identity(callable, runtime);
            },
            ConstantValue::AbsolutePointer { ty, .. } => {
                self.type_queue.push_back((*ty, runtime));
            },
            ConstantValue::TypeInfo { owner, id } => {
                if id.is_published_image() {
                    if !self
                        .published_type_infos
                        .values()
                        .any(|graph| graph.get(*id).is_some())
                    {
                        return Err(FrozenSemanticImageError::MissingPublishedTypeInfo(*id));
                    }
                    self.published_info_queue.push_back(*id);
                } else {
                    self.info_queue.push_back((*owner, *id, runtime));
                }
            },
            ConstantValue::Any { witness, .. } => {
                self.type_queue.push_back((*witness, runtime));
                let info = self
                    .type_infos
                    .get(&self.execution_owner)
                    .and_then(|store| store.find_source_type(*witness))
                    .ok_or(FrozenSemanticImageError::MissingTypeInfoForAny {
                        owner: self.execution_owner,
                        witness: *witness,
                    })?;
                self.info_queue
                    .push_back((self.execution_owner, info, runtime));
            },
            ConstantValue::ArrayDescriptor { ty, .. }
            | ConstantValue::Aggregate { ty, .. }
            | ConstantValue::ArrayStorage { ty, .. } => {
                self.type_queue.push_back((*ty, runtime));
            },
            ConstantValue::Code { owner, handle } => {
                self.visit_code(*owner, handle.version, Some(handle.root), None, runtime)?;
            },
            ConstantValue::CodeNode { owner, handle } => {
                self.visit_code(*owner, handle.version, None, Some(handle.node), runtime)?;
            },
            ConstantValue::Error
            | ConstantValue::Bool(_)
            | ConstantValue::Integer(_)
            | ConstantValue::Float(_)
            | ConstantValue::String(_)
            | ConstantValue::Character(_)
            | ConstantValue::Null
            | ConstantValue::DataPointer { .. } => {},
        }
        for child in value.child_constants() {
            self.constant_queue.push_back((child, runtime));
        }
        Ok(())
    }

    fn visit_callable_identity(
        &mut self,
        callable: &jai_semantic_model::ExecutableCallableIdentity,
        runtime: bool,
    ) {
        if let jai_semantic_model::ExecutableCallableOrigin::GeneratedInitializer {
            target, ..
        } = &callable.origin
        {
            self.type_queue.push_back((*target, runtime));
        }
        if let Some(specialization) = &callable.specialization {
            for entry in specialization.substitution.iter() {
                match &entry.value {
                    jai_semantic_model::SubstitutionValue::Type(ty) => {
                        self.type_queue.push_back((*ty, runtime));
                    },
                    jai_semantic_model::SubstitutionValue::Value(value) => {
                        self.type_queue
                            .extend(value.local_types().map(|ty| (ty, runtime)));
                        self.constant_queue
                            .extend(value.constant().map(|constant| (constant, runtime)));
                    },
                }
            }
        }
    }

    fn visit_constant_expression(&mut self, expression: &ConstantExpression, runtime: bool) {
        match expression.kind() {
            ConstantExpressionKind::Resolved(id) => self.constant_queue.push_back((*id, runtime)),
            ConstantExpressionKind::Member { base, .. }
            | ConstantExpressionKind::Prefix { value: base, .. }
            | ConstantExpressionKind::NumericCast { value: base, .. }
            | ConstantExpressionKind::WrappedInteger { value: base, .. } => {
                self.visit_constant_expression(base, runtime)
            },
            ConstantExpressionKind::Infix { left, right, .. } => {
                self.visit_constant_expression(left, runtime);
                self.visit_constant_expression(right, runtime);
            },
            ConstantExpressionKind::Conditional {
                condition,
                then,
                otherwise,
            } => {
                for part in [condition, then, otherwise] {
                    self.visit_constant_expression(part, runtime);
                }
            },
            ConstantExpressionKind::Literal(_)
            | ConstantExpressionKind::LiteralBytes(_)
            | ConstantExpressionKind::Name(_)
            | ConstantExpressionKind::RuntimeValue(_)
            | ConstantExpressionKind::RequiresExecution(_)
            | ConstantExpressionKind::Binder(_) => {},
        }
    }

    fn visit_code(
        &mut self,
        owner: MetadataOwnerId,
        version: CodeTreeVersion,
        root: Option<CodeNodeId>,
        node: Option<CodeNodeId>,
        runtime: bool,
    ) -> Result<(), FrozenSemanticImageError> {
        let image = if let Some(image) = self.code_graphs.get(&(owner, version)) {
            Arc::clone(image)
        } else {
            (self.code_graph_resolver)(owner, version)?
        };
        let tree = image
            .tree(owner.into(), version)
            .ok_or(FrozenSemanticImageError::MissingCodeTree { owner, version })?
            .tree();
        if root.is_some_and(|root| root != tree.root)
            || node.is_some_and(|node| tree.nodes.get(node.0 as usize).is_none())
        {
            return Err(FrozenSemanticImageError::InvalidCodeAnchor {
                owner,
                version,
                node: root.or(node).unwrap_or(tree.root),
            });
        }
        for pin in image.pins() {
            pin.try_visit_capture_environments(|environment| {
                if let Some(bindings) = environment.get::<jai_semantic_model::CodeCaptureBindings>()
                {
                    if bindings.store_owner != self.records.owner_id() {
                        return Err(FrozenSemanticImageError::CaptureStoreMismatch {
                            expected: self.records.owner_id(),
                            actual: bindings.store_owner,
                        });
                    }
                    for graph in bindings.published_type_infos.values() {
                        self.retain_published_type_info_graph(graph.clone())?;
                    }
                }
                environment.visit_types(&mut |ty| self.type_queue.push_back((ty, false)));
                environment
                    .visit_constants(&mut |value| self.constant_queue.push_back((value, false)));
                Ok::<_, FrozenSemanticImageError>(())
            })?;
            let graph_owner = MetadataOwnerId::from(pin.owner());
            let graph_version = pin.version();
            self.demand
                .code_revisions
                .insert((graph_owner, graph_version));
            self.code_graphs
                .entry((graph_owner, graph_version))
                .or_insert_with(|| Arc::clone(&image));
            for node in &pin.tree().nodes {
                let bindings = pin
                    .capture_environment_for(node.id)
                    .and_then(|environment| {
                        environment.get::<jai_semantic_model::CodeCaptureBindings>()
                    });
                if let Some(id) = node.type_info_id {
                    if id.is_published_image() {
                        if !bindings
                            .is_some_and(|bindings| bindings.published_type_infos.contains_key(&id))
                        {
                            return Err(FrozenSemanticImageError::MissingPublishedTypeInfo(id));
                        }
                        self.published_info_queue.push_back(id);
                    } else {
                        self.info_queue.push_back((graph_owner, id, runtime));
                    }
                }
            }
        }
        Ok(())
    }

    fn retain_published_type_info_graph(
        &mut self,
        graph: jai_semantic_model::PublishedTypeInfoGraph,
    ) -> Result<(), FrozenSemanticImageError> {
        self.include_published_type_info_graph(Arc::new(graph), true)
    }

    fn include_published_type_info_graph(
        &mut self,
        graph: Arc<jai_semantic_model::PublishedTypeInfoGraph>,
        demand_root: bool,
    ) -> Result<(), FrozenSemanticImageError> {
        if !graph.root.is_published_image() || graph.get(graph.root).is_none() {
            return Err(FrozenSemanticImageError::InvalidPublishedTypeInfoSource(
                graph.root,
            ));
        }
        for info in graph.infos() {
            let receipt = graph.source_receipt(info.id).ok_or(
                FrozenSemanticImageError::InvalidPublishedTypeInfoSource(info.id),
            )?;
            let source_info = graph.source_info(info.id).ok_or(
                FrozenSemanticImageError::InvalidPublishedTypeInfoSource(info.id),
            )?;
            if !info.id.is_published_image()
                || receipt.root_type() != info.source.ty.type_id()
                || receipt.owner_id() != info.source.ty.owner()
                || source_info.source != info.source
                || source_info.id != info.id
            {
                return Err(FrozenSemanticImageError::InvalidPublishedTypeInfoSource(
                    info.id,
                ));
            }
            for previous in self.published_type_infos.values() {
                if let Some(previous_info) = previous.get(info.id) {
                    let previous_receipt = previous.source_receipt(info.id).ok_or(
                        FrozenSemanticImageError::InvalidPublishedTypeInfoSource(info.id),
                    )?;
                    let previous_source_info = previous.source_info(info.id).ok_or(
                        FrozenSemanticImageError::InvalidPublishedTypeInfoSource(info.id),
                    )?;
                    let compatible = previous_info == info
                        && previous_source_info == source_info
                        && (previous_receipt.compatible_facts(receipt)
                            || receipt.compatible_facts(previous_receipt))
                        && graph.constants.iter().all(|(constant, value)| {
                            previous
                                .constants
                                .get(constant)
                                .is_none_or(|previous_value| {
                                    previous_value == value
                                        && previous.source_constant_id(*constant)
                                            == graph.source_constant_id(*constant)
                                })
                        })
                        && match (
                            previous.generation_inputs(info.id),
                            graph.generation_inputs(info.id),
                        ) {
                            (Some(previous), Some(incoming)) => {
                                previous.compatible_for_reuse(incoming).is_ok()
                                    && incoming.compatible_for_reuse(previous).is_ok()
                            },
                            (None, None) => true,
                            _ => false,
                        };
                    if !compatible {
                        return Err(FrozenSemanticImageError::ConflictingPublishedTypeInfo(
                            info.id,
                        ));
                    }
                }
            }
        }
        for constant in graph.constants.keys() {
            if graph.source_constant_id(*constant).is_none() {
                return Err(FrozenSemanticImageError::InvalidPublishedTypeInfoSource(
                    graph.root,
                ));
            }
        }
        let root = graph.root;
        if let Some(previous) = self.published_type_infos.get(&graph.root)
            && (previous.compatible_for_reuse(&graph).is_err()
                || graph.compatible_for_reuse(previous).is_err())
        {
            return Err(FrozenSemanticImageError::ConflictingPublishedTypeInfo(
                graph.root,
            ));
        }
        self.published_type_infos.entry(graph.root).or_insert(graph);
        if demand_root {
            self.published_info_queue.push_back(root);
        }
        Ok(())
    }

    fn visit_published_type_info(
        &mut self,
        id: TypeInfoId,
    ) -> Result<(), FrozenSemanticImageError> {
        if !self.visited_published_type_infos.insert(id) {
            return Ok(());
        }
        let graph = self
            .published_type_infos
            .values()
            .find(|graph| graph.get(id).is_some())
            .cloned()
            .ok_or(FrozenSemanticImageError::MissingPublishedTypeInfo(id))?;
        let info = graph
            .get(id)
            .ok_or(FrozenSemanticImageError::MissingPublishedTypeInfo(id))?;
        let receipt = graph
            .source_receipt(id)
            .ok_or(FrozenSemanticImageError::InvalidPublishedTypeInfoSource(id))?;
        if receipt.root_type() != info.source.ty.type_id()
            || receipt.owner_id() != info.source.ty.owner()
            || graph.source_info(id).is_none()
        {
            return Err(FrozenSemanticImageError::InvalidPublishedTypeInfoSource(id));
        }
        self.demand.published_type_infos.insert(id);
        for record in info.schema_record_names() {
            let layout_type = self
                .demand
                .descriptor_layout(record)
                .or_else(|| self.records.declared_struct_type(record))
                .ok_or_else(|| FrozenSemanticImageError::MissingTypeInfoLayout {
                    id,
                    record: record.into(),
                })?;
            self.type_queue.push_back((layout_type, false));
        }
        for child in info.data.referenced_type_infos() {
            if child.published_image_index().is_none() {
                return Err(FrozenSemanticImageError::InvalidPublishedTypeInfoSource(id));
            }
            self.published_info_queue.push_back(child);
        }
        match &info.data {
            TypeInfoData::Struct {
                constant_storage,
                tagged_union_bindings,
                ..
            } => {
                for entry in constant_storage {
                    match &entry.value {
                        jai_semantic_model::TypeInfoConstant::Type(child) => {
                            self.published_info_queue.push_back(*child)
                        },
                        jai_semantic_model::TypeInfoConstant::Value(value) => {
                            self.visit_published_constant_value(&graph, value, true)?;
                        },
                    }
                }
                for (_, constant) in tagged_union_bindings {
                    self.visit_published_constant(&graph, *constant)?;
                }
            },
            TypeInfoData::Enum { values, .. } => {
                for value in values {
                    self.visit_published_constant_value(&graph, value, true)?;
                }
            },
            TypeInfoData::None
            | TypeInfoData::Integer { .. }
            | TypeInfoData::Float { .. }
            | TypeInfoData::Pointer { .. }
            | TypeInfoData::Array { .. }
            | TypeInfoData::Procedure { .. }
            | TypeInfoData::Variant { .. } => {},
        }
        Ok(())
    }

    fn visit_published_constant(
        &mut self,
        owner_graph: &jai_semantic_model::PublishedTypeInfoGraph,
        id: ConstId,
    ) -> Result<(), FrozenSemanticImageError> {
        if !self.visited_published_constants.insert(id) {
            return Ok(());
        }
        let Some(graph) = self
            .published_type_infos
            .values()
            .find(|graph| graph.constants.contains_key(&id))
            .cloned()
        else {
            return Err(FrozenSemanticImageError::InvalidPublishedTypeInfoSource(
                owner_graph.root,
            ));
        };
        let value = graph.constants.get(&id).ok_or(
            FrozenSemanticImageError::InvalidPublishedTypeInfoSource(graph.root),
        )?;
        if graph
            .source_constant_id(id)
            .and_then(|source| graph.source_data().records().constant_record(source))
            .is_none()
        {
            return Err(FrozenSemanticImageError::InvalidPublishedTypeInfoSource(
                graph.root,
            ));
        }
        self.visit_published_constant_value(&graph, value, true)
    }

    fn visit_published_constant_value(
        &mut self,
        graph: &jai_semantic_model::PublishedTypeInfoGraph,
        value: &ConstantValue,
        runtime: bool,
    ) -> Result<(), FrozenSemanticImageError> {
        let source_records = graph.source_data().records();
        let require_source_type = |ty: TypeId| {
            source_records.type_record(ty).ok_or(
                FrozenSemanticImageError::InvalidPublishedTypeInfoSource(graph.root),
            )
        };
        match value {
            ConstantValue::TypeInfo { id, .. } => {
                if !id.is_published_image() {
                    return Err(FrozenSemanticImageError::InvalidPublishedTypeInfoSource(
                        graph.root,
                    ));
                }
                self.published_info_queue.push_back(*id);
            },
            ConstantValue::Code { owner, handle } => {
                self.visit_code(*owner, handle.version, Some(handle.root), None, runtime)?;
            },
            ConstantValue::CodeNode { owner, handle } => {
                self.visit_code(*owner, handle.version, None, Some(handle.node), runtime)?;
            },
            ConstantValue::Any { witness, .. } => {
                let _ = require_source_type(*witness)?;
                // Resolve in the graph carrying this constant. A procedure
                // declaration with the same signature is not an Any witness.
                let info = graph.source_type_info_id(*witness).ok_or(
                    FrozenSemanticImageError::MissingTypeInfoForAny {
                        owner: self.execution_owner,
                        witness: *witness,
                    },
                )?;
                self.published_info_queue.push_back(info);
            },
            ConstantValue::Type(ty)
            | ConstantValue::AbsolutePointer { ty, .. }
            | ConstantValue::Procedure { ty, .. }
            | ConstantValue::ArrayDescriptor { ty, .. }
            | ConstantValue::Aggregate { ty, .. }
            | ConstantValue::ArrayStorage { ty, .. } => {
                let _ = require_source_type(*ty)?;
            },
            ConstantValue::ProcedureAddress {
                ty,
                callable_signature,
                ..
            } => {
                let _ = require_source_type(*ty)?;
                if let Some(signature) = callable_signature {
                    let _ = require_source_type(*signature)?;
                }
            },
            ConstantValue::Storage { ty, storage } => {
                let _ = require_source_type(*ty)?;
                for piece in storage.pieces() {
                    let _ = require_source_type(piece.source_type())?;
                }
            },
            ConstantValue::Error
            | ConstantValue::Bool(_)
            | ConstantValue::Integer(_)
            | ConstantValue::Float(_)
            | ConstantValue::String(_)
            | ConstantValue::Character(_)
            | ConstantValue::Null
            | ConstantValue::DataPointer { .. } => {},
        }
        for child in value.child_constants() {
            if child.published_image_index().is_none() {
                return Err(FrozenSemanticImageError::InvalidPublishedTypeInfoSource(
                    graph.root,
                ));
            }
            self.visit_published_constant(graph, child)?;
        }
        Ok(())
    }

    fn visit_type_info(
        &mut self,
        owner: MetadataOwnerId,
        id: TypeInfoId,
        runtime: bool,
    ) -> Result<(), FrozenSemanticImageError> {
        if id.is_published_image() {
            self.published_info_queue.push_back(id);
            return Ok(());
        }
        if !self.visited_type_infos.insert((owner, id, runtime)) {
            return Ok(());
        }
        self.demand.type_infos.insert((owner, id));
        let store = self
            .type_infos
            .get(&owner)
            .ok_or(FrozenSemanticImageError::MissingTypeInfo { owner, id })?;
        if store.metadata_owner() != Some(owner) {
            return Err(FrozenSemanticImageError::MetadataOwnerMismatch {
                expected: owner,
                actual: store.metadata_owner(),
            });
        }
        store
            .verify_record(id)
            .map_err(|error| FrozenSemanticImageError::InvalidTypeInfo {
                owner,
                id,
                error: Box::new(error),
            })?;
        let info = store
            .get(id)
            .cloned()
            .ok_or(FrozenSemanticImageError::MissingTypeInfo { owner, id })?;
        if !info.source.target.same_semantics(&self.target) {
            return Err(FrozenSemanticImageError::WrongTarget);
        }
        if info.source.ty.owner() != self.records.owner_id() {
            return Err(FrozenSemanticImageError::ReflectionStoreMismatch {
                owner,
                id,
                expected: self.records.owner_id(),
                actual: info.source.ty.owner(),
            });
        }
        for record in info.schema_record_names() {
            let layout_type = self
                .demand
                .descriptor_layout(record)
                .or_else(|| self.records.declared_struct_type(record))
                .ok_or_else(|| FrozenSemanticImageError::MissingTypeInfoLayout {
                    id,
                    record: record.into(),
                })?;
            self.type_queue.push_back((layout_type, false));
        }
        // Descriptive records still carry a source identity even when their
        // source has no executable layout.
        self.visit_nominal_type(info.source.ty.type_id())?;
        if requires_source_layout(&info, store, &|ty| self.records.type_record(ty), &|id| {
            self.records.nominal_aggregate_arity(id)
        }) {
            self.type_queue
                .push_back((info.source.ty.type_id(), runtime));
        }
        for child in info.data.referenced_type_infos() {
            self.info_queue.push_back((owner, child, runtime));
        }
        match &info.data {
            TypeInfoData::Struct {
                constant_storage,
                tagged_union_bindings,
                ..
            } => {
                for entry in constant_storage {
                    if let jai_semantic_model::TypeInfoConstant::Value(value) = &entry.value {
                        self.visit_constant_value(value, runtime)?;
                    }
                }
                self.constant_queue
                    .extend(tagged_union_bindings.iter().map(|(_, id)| (*id, runtime)));
            },
            TypeInfoData::Enum { values, .. } => {
                for value in values {
                    self.visit_constant_value(value, runtime)?;
                }
            },
            TypeInfoData::None
            | TypeInfoData::Integer { .. }
            | TypeInfoData::Float { .. }
            | TypeInfoData::Pointer { .. }
            | TypeInfoData::Array { .. }
            | TypeInfoData::Procedure { .. }
            | TypeInfoData::Variant { .. } => {},
        }
        Ok(())
    }
}

trait PushBackOption<T> {
    fn push_back_opt(&mut self, value: Option<T>);
}

impl<T> PushBackOption<T> for VecDeque<T> {
    fn push_back_opt(&mut self, value: Option<T>) {
        if let Some(value) = value {
            self.push_back(value);
        }
    }
}
