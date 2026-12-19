use std::borrow::Borrow;
use std::collections::BTreeMap;
use std::sync::Arc;

use jai_codetree::{
    CodeGraphImage, CodeGraphImageError, CodeHandle, CodeNodeHandle, CodeTree, CodeTreeVersion,
    PublishedCodeTree,
};
use jai_semantic_model::{
    AggregateId, AggregateStore, ConstId, ConstantInterner, ConstantValue, MetadataOwnerId,
    SemanticImageRecords, SemanticStoresBuilder, SemanticStoresImage, SemanticUniverseId,
    TargetSpec, Type, TypeId, TypeInfoGraph, TypeInfoId, TypeInfoRead, TypeInterner,
};

use super::{Function, InstructionKind, Projection, VerifyConstantLabel, VerifyError};

mod error;
mod manifest;
#[cfg(test)]
mod tests;

pub use error::FrozenSemanticImageError;
use error::frozen_error;
use manifest::DemandBuilder;
pub use manifest::{FrozenSemanticRoots, SemanticDemandManifest};

/// Checked allocator value retained by an executable for Compiler reply storage.
#[derive(Clone, Copy, Debug)]
pub struct DefaultAllocator {
    ty: TypeId,
    value: ConstId,
}

impl DefaultAllocator {
    pub fn ty(self) -> TypeId {
        self.ty
    }

    pub fn value(self) -> ConstId {
        self.value
    }
}

/// Layout-consuming uses in immutable graph body order. Offsets let empty
/// bodies and duplicate type IDs share one flat allocation.
#[derive(Debug, Default)]
pub(crate) struct FrozenLayoutUses {
    ends: Vec<usize>,
    types: Vec<TypeId>,
}

impl FrozenLayoutUses {
    pub(crate) fn body(&self, ordinal: usize) -> &[TypeId] {
        let start = ordinal.checked_sub(1).map_or(0, |i| self.ends[i]);
        &self.types[start..self.ends[ordinal]]
    }
}

/// Immutable semantic backing for one executable product.
///
/// The interners intentionally retain their original numeric IDs. They are
/// private authority, while the public lookup methods enforce the exact
/// [`SemanticDemandManifest`]. CodeTree dependencies are retained as immutable,
/// owner-qualified graph images; editable stores never enter this image.
#[derive(Clone, Debug)]
pub struct FrozenSemanticImage {
    // Only the graph constructor witnesses all bodies in a single demand closure.
    graph_uses: Option<(
        std::sync::Weak<crate::graph::GraphFunctions>,
        Arc<FrozenLayoutUses>,
    )>,
    stores: Arc<SemanticStoresImage>,
    available_nominal_records: AvailableNominalRecords,
    target: TargetSpec,
    execution_owner: MetadataOwnerId,
    type_infos: BTreeMap<MetadataOwnerId, TypeInfoGraph>,
    published_type_infos: BTreeMap<TypeInfoId, Arc<jai_semantic_model::PublishedTypeInfoGraph>>,
    code_graphs: BTreeMap<(MetadataOwnerId, CodeTreeVersion), Arc<CodeGraphImage>>,
    roots: FrozenSemanticRoots,
    demand: SemanticDemandManifest,
    default_allocator: Option<DefaultAllocator>,
    emitted_preentry_layout: Option<AggregateId>,
}

// Sorted by aggregate ID. These original records support inspection only;
// they must never enter the selected physical stores used by layout or demand.
type AvailableNominalRecords = Arc<[(AggregateId, Arc<jai_semantic_model::AggregateDef>)]>;

struct PreparedFrozenImage {
    target: TargetSpec,
    execution_owner: MetadataOwnerId,
    type_infos: BTreeMap<MetadataOwnerId, TypeInfoGraph>,
    published_type_infos: BTreeMap<TypeInfoId, Arc<jai_semantic_model::PublishedTypeInfoGraph>>,
    code_graphs: BTreeMap<(MetadataOwnerId, CodeTreeVersion), Arc<CodeGraphImage>>,
    roots: FrozenSemanticRoots,
    demand: SemanticDemandManifest,
}

impl PreparedFrozenImage {
    fn finish(
        self,
        stores: SemanticStoresImage,
        available_nominal_records: AvailableNominalRecords,
    ) -> FrozenSemanticImage {
        FrozenSemanticImage {
            graph_uses: None,
            stores: Arc::new(stores),
            available_nominal_records,
            target: self.target,
            execution_owner: self.execution_owner,
            type_infos: self.type_infos,
            published_type_infos: self.published_type_infos,
            code_graphs: self.code_graphs,
            roots: self.roots,
            demand: self.demand,
            default_allocator: None,
            emitted_preentry_layout: None,
        }
    }
}

fn code_graph_image_error(
    owner: MetadataOwnerId,
    version: CodeTreeVersion,
    error: CodeGraphImageError,
) -> FrozenSemanticImageError {
    match error {
        CodeGraphImageError::MissingGraph {
            owner: graph_owner,
            version: graph_version,
        } => FrozenSemanticImageError::MissingCodeTree {
            owner: graph_owner.into(),
            version: graph_version,
        },
        other => FrozenSemanticImageError::InvalidCodeGraph {
            owner,
            version,
            error: Box::new(other),
        },
    }
}

impl FrozenSemanticImage {
    /// Retain a checked allocator constant already included in this image's demand.
    pub fn with_default_allocator(mut self, ty: TypeId, value: ConstId) -> Option<Self> {
        match self.get_constant(value)? {
            ConstantValue::Aggregate { ty: value_ty, .. } if *value_ty == ty => {},
            _ => return None,
        }
        self.default_allocator = Some(DefaultAllocator { ty, value });
        Some(self)
    }

    /// The selected Preload allocator for Compiler replies, if one was issued.
    pub fn default_allocator(&self) -> Option<DefaultAllocator> {
        self.default_allocator
    }

    /// Derive the executable's exact semantic demand before freezing a
    /// construction image. The same demand walk is used by final image
    /// construction, so pre-seal selection cannot omit a later encoding input.
    pub fn demand_from_semantic_records<I, TI, CI>(
        records: &jai_semantic_model::SemanticRecords<'_>,
        target: TargetSpec,
        execution_owner: MetadataOwnerId,
        type_infos: TI,
        code_trees: CI,
        roots: FrozenSemanticRoots,
        functions: I,
    ) -> Result<SemanticDemandManifest, FrozenSemanticImageError>
    where
        I: IntoIterator,
        I::Item: Borrow<Function>,
        TI: IntoIterator<Item = (MetadataOwnerId, TypeInfoGraph)>,
        CI: IntoIterator<Item = PublishedCodeTree>,
    {
        if execution_owner.0 == 0 {
            return Err(FrozenSemanticImageError::InvalidExecutionOwner(
                execution_owner,
            ));
        }
        let type_infos = unique_type_info_map(type_infos)?;
        let code_trees = unique_code_tree_map(code_trees)?;
        let resolve_code_graph = |owner, version| {
            let primary = code_trees
                .get(&(owner, version))
                .cloned()
                .ok_or(FrozenSemanticImageError::MissingCodeTree { owner, version })?;
            CodeGraphImage::close(primary, |graph_owner, graph_version| {
                code_trees
                    .get(&(MetadataOwnerId::from(graph_owner), graph_version))
                    .cloned()
            })
            .map(Arc::new)
            .map_err(|error| code_graph_image_error(owner, version, error))
        };
        let demand = DemandBuilder::new(
            records,
            target,
            execution_owner,
            &type_infos,
            &resolve_code_graph,
            &roots,
            functions,
            None,
        )?
        .build()?;
        Ok(demand.manifest)
    }

    /// Derive demand against a frozen entry and its selected body data.
    pub fn demand_from_image_records<I, TI, CI>(
        records: &SemanticImageRecords<'_>,
        target: TargetSpec,
        execution_owner: MetadataOwnerId,
        type_infos: TI,
        code_trees: CI,
        roots: FrozenSemanticRoots,
        functions: I,
    ) -> Result<SemanticDemandManifest, FrozenSemanticImageError>
    where
        I: IntoIterator,
        I::Item: Borrow<Function>,
        TI: IntoIterator<Item = (MetadataOwnerId, TypeInfoGraph)>,
        CI: IntoIterator<Item = PublishedCodeTree>,
    {
        Ok(Self::prepare(
            records,
            target,
            execution_owner,
            type_infos,
            code_trees,
            roots,
            functions,
            None,
        )?
        .demand)
    }

    /// Build an image from the exact functions that will execute.
    ///
    /// The manifest is always computed here. Callers cannot provide a smaller
    /// hand-written set and accidentally authorize only the first layer of a
    /// nested type, constant, TypeInfo graph, or CodeTree value.
    pub fn from_functions<I, TI, CI>(
        stores: SemanticStoresImage,
        target: TargetSpec,
        execution_owner: MetadataOwnerId,
        type_infos: TI,
        code_trees: CI,
        functions: I,
    ) -> Result<Self, FrozenSemanticImageError>
    where
        I: IntoIterator,
        I::Item: Borrow<Function>,
        TI: IntoIterator<Item = (MetadataOwnerId, TypeInfoGraph)>,
        CI: IntoIterator<Item = PublishedCodeTree>,
    {
        Self::from_functions_with_roots(
            stores,
            target,
            execution_owner,
            type_infos,
            code_trees,
            FrozenSemanticRoots::default(),
            functions,
        )
    }

    pub fn from_functions_with_roots<I, TI, CI>(
        stores: SemanticStoresImage,
        target: TargetSpec,
        execution_owner: MetadataOwnerId,
        type_infos: TI,
        code_trees: CI,
        roots: FrozenSemanticRoots,
        functions: I,
    ) -> Result<Self, FrozenSemanticImageError>
    where
        I: IntoIterator,
        I::Item: Borrow<Function>,
        TI: IntoIterator<Item = (MetadataOwnerId, TypeInfoGraph)>,
        CI: IntoIterator<Item = PublishedCodeTree>,
    {
        let prepared = Self::prepare(
            &stores.image_records(),
            target,
            execution_owner,
            type_infos,
            code_trees,
            roots,
            functions,
            None,
        )?;
        Ok(prepared.finish(stores, Arc::default()))
    }

    /// Compute one demand closure for every body in this graph. The image may
    /// then authorize the unchanged body set as a unit at program seal. It
    /// grants no authority to another graph with merely equal keys.
    pub fn from_graph_with_roots<TI, CI>(
        stores: SemanticStoresImage,
        target: TargetSpec,
        execution_owner: MetadataOwnerId,
        type_infos: TI,
        code_trees: CI,
        roots: FrozenSemanticRoots,
        graph: &crate::ExecutableGraph,
    ) -> Result<Self, FrozenSemanticImageError>
    where
        TI: IntoIterator<Item = (MetadataOwnerId, TypeInfoGraph)>,
        CI: IntoIterator<Item = PublishedCodeTree>,
    {
        let mut uses = FrozenLayoutUses::default();
        let prepared = Self::prepare(
            &stores.image_records(),
            target,
            execution_owner,
            type_infos,
            code_trees,
            roots,
            graph.functions().map(|(_, function)| function),
            Some(&mut uses),
        )?;
        let mut image = prepared.finish(stores, Arc::default());
        image.graph_uses = Some((Arc::downgrade(graph.body_backing()), Arc::new(uses)));
        Ok(image)
    }

    pub(crate) fn layout_uses_for(
        &self,
        graph: &crate::ExecutableGraph,
    ) -> Option<&FrozenLayoutUses> {
        let (bodies, uses) = self.graph_uses.as_ref()?;
        std::ptr::eq(bodies.as_ptr(), Arc::as_ptr(graph.body_backing())).then_some(uses)
    }

    #[cfg(test)]
    pub(crate) fn covers_graph(&self, graph: &crate::ExecutableGraph) -> bool {
        self.layout_uses_for(graph).is_some()
    }

    /// Seal the original completed construction, including admitted helpers
    /// and selected aggregate revisions, without consulting a live store.
    pub fn from_image_records_with_roots<I, TI, CI>(
        records: &SemanticImageRecords<'_>,
        target: TargetSpec,
        execution_owner: MetadataOwnerId,
        type_infos: TI,
        code_trees: CI,
        roots: FrozenSemanticRoots,
        functions: I,
    ) -> Result<Self, FrozenSemanticImageError>
    where
        I: IntoIterator,
        I::Item: Borrow<Function>,
        TI: IntoIterator<Item = (MetadataOwnerId, TypeInfoGraph)>,
        CI: IntoIterator<Item = PublishedCodeTree>,
    {
        let prepared = Self::prepare(
            records,
            target,
            execution_owner,
            type_infos,
            code_trees,
            roots,
            functions,
            None,
        )?;
        let stores = records
            .selected_execution_stores(
                prepared.demand.types(),
                prepared.demand.constants(),
                prepared.demand.aggregates(),
                prepared.demand.concrete_aggregates(),
            )
            .map_err(|error| match error {
                jai_semantic_model::SemanticInputError::MissingType(id) => {
                    FrozenSemanticImageError::MissingType(id)
                },
                jai_semantic_model::SemanticInputError::MissingConstant(id) => {
                    FrozenSemanticImageError::MissingConstant(id)
                },
                jai_semantic_model::SemanticInputError::MissingAggregate(id) => {
                    FrozenSemanticImageError::MissingAggregate(id)
                },
                other => FrozenSemanticImageError::ExecutableRecordConflict(other),
            })?;
        // A selected image excludes nominal-only definitions from its
        // physical store. Preserve inspection of demanded records already
        // visible in the input, without exposing projection-only shells.
        let available_nominal_records = prepared
            .demand
            .aggregates()
            .difference(prepared.demand.concrete_aggregates())
            .filter_map(|&id| records.aggregate_record(id).map(|record| (id, record)))
            .collect();
        Ok(prepared.finish(stores, available_nominal_records))
    }

    fn prepare<I, TI, CI>(
        records: &SemanticImageRecords<'_>,
        target: TargetSpec,
        execution_owner: MetadataOwnerId,
        type_infos: TI,
        code_trees: CI,
        roots: FrozenSemanticRoots,
        functions: I,
        uses: Option<&mut FrozenLayoutUses>,
    ) -> Result<PreparedFrozenImage, FrozenSemanticImageError>
    where
        I: IntoIterator,
        I::Item: Borrow<Function>,
        TI: IntoIterator<Item = (MetadataOwnerId, TypeInfoGraph)>,
        CI: IntoIterator<Item = PublishedCodeTree>,
    {
        if execution_owner.0 == 0 {
            return Err(FrozenSemanticImageError::InvalidExecutionOwner(
                execution_owner,
            ));
        }
        let type_infos = unique_type_info_map(type_infos)?;
        let code_trees = unique_code_tree_map(code_trees)?;
        if let Some(store) = type_infos.get(&execution_owner)
            && store.metadata_owner() != Some(execution_owner)
        {
            return Err(FrozenSemanticImageError::MetadataOwnerMismatch {
                expected: execution_owner,
                actual: store.metadata_owner(),
            });
        }
        let resolve_code_graph = |owner, version| {
            let primary = code_trees
                .get(&(owner, version))
                .cloned()
                .ok_or(FrozenSemanticImageError::MissingCodeTree { owner, version })?;
            CodeGraphImage::close(primary, |graph_owner, graph_version| {
                code_trees
                    .get(&(MetadataOwnerId::from(graph_owner), graph_version))
                    .cloned()
            })
            .map(Arc::new)
            .map_err(|error| code_graph_image_error(owner, version, error))
        };
        let manifest::BuiltDemand {
            manifest: demand,
            code_graphs,
            published_type_infos,
        } = DemandBuilder::new(
            records,
            target,
            execution_owner,
            &type_infos,
            &resolve_code_graph,
            &roots,
            functions,
            uses,
        )?
        .build()?;

        let selected_type_infos = select_type_info_records(&type_infos, &demand.type_infos);

        Ok(PreparedFrozenImage {
            target,
            execution_owner,
            type_infos: selected_type_infos,
            published_type_infos,
            code_graphs,
            roots,
            demand,
        })
    }

    pub fn from_function(
        stores: SemanticStoresImage,
        target: TargetSpec,
        execution_owner: MetadataOwnerId,
        type_infos: impl IntoIterator<Item = (MetadataOwnerId, TypeInfoGraph)>,
        code_trees: impl IntoIterator<Item = PublishedCodeTree>,
        function: &Function,
    ) -> Result<Self, FrozenSemanticImageError> {
        Self::from_functions(
            stores,
            target,
            execution_owner,
            type_infos,
            code_trees,
            std::iter::once(function),
        )
    }

    pub fn from_function_with_roots(
        stores: SemanticStoresImage,
        target: TargetSpec,
        execution_owner: MetadataOwnerId,
        type_infos: impl IntoIterator<Item = (MetadataOwnerId, TypeInfoGraph)>,
        code_trees: impl IntoIterator<Item = PublishedCodeTree>,
        roots: FrozenSemanticRoots,
        function: &Function,
    ) -> Result<Self, FrozenSemanticImageError> {
        Self::from_functions_with_roots(
            stores,
            target,
            execution_owner,
            type_infos,
            code_trees,
            roots,
            std::iter::once(function),
        )
    }

    pub fn universe_id(&self) -> SemanticUniverseId {
        self.stores.universe_id()
    }

    pub fn semantic_store_owner(&self) -> jai_semantic_model::SemanticStoreOwnerId {
        self.stores.owner_id()
    }

    pub fn authenticates_type_receipt(
        &self,
        receipt: &jai_semantic_model::SemanticTypeReceipt,
    ) -> bool {
        receipt.authenticates_stores(&self.stores)
    }

    pub fn target(&self) -> &TargetSpec {
        &self.target
    }

    pub fn execution_owner(&self) -> MetadataOwnerId {
        self.execution_owner
    }

    pub fn demand_manifest(&self) -> &SemanticDemandManifest {
        &self.demand
    }

    /// Checked semantic type lookup. The copied interner may contain IDs that
    /// are not part of this executable; those IDs remain inaccessible here.
    pub fn get_type(&self, id: TypeId) -> Option<&Type> {
        self.demand
            .contains_type(id)
            .then(|| self.stores.types().get(id))?
    }

    pub fn get_constant(&self, id: ConstId) -> Option<&ConstantValue> {
        self.demand
            .contains_constant(id)
            .then(|| self.stores.constants().get(id))?
    }

    #[cfg(test)]
    pub(crate) fn has_nominal_aggregate(&self, id: AggregateId) -> bool {
        self.nominal_aggregate_header(id).is_some()
    }

    pub(crate) fn nominal_aggregate_header(
        &self,
        id: AggregateId,
    ) -> Option<(
        jai_semantic_model::AggregateKind,
        jai_semantic_model::AggregateArity,
    )> {
        self.demand
            .contains_aggregate(id)
            .then(|| self.stores.nominal_aggregate_header(id))?
    }

    /// Admit the exact frame record already emitted by the pre-entry constructor.
    /// This authorizes storage metadata, not a declaration-default recipe.
    pub fn with_emitted_preentry_layout(
        mut self,
        record: &jai_semantic_model::AggregateDef,
    ) -> Result<Self, FrozenSemanticImageError> {
        if self.roots.native_functions
            || record.source_complete
            || record.context_extent.is_none()
            || !self.demand.concrete_aggregates().contains(&record.id)
            || !self
                .get_aggregate(record.id)
                .is_some_and(|selected| std::ptr::eq(selected, record))
        {
            return Err(FrozenSemanticImageError::ExecutableRecordConflict(
                jai_semantic_model::SemanticInputError::ChangedAggregate(record.id),
            ));
        }
        self.emitted_preentry_layout = Some(record.id);
        Ok(self)
    }

    pub(crate) fn emitted_preentry_layout(&self) -> Option<AggregateId> {
        self.emitted_preentry_layout
    }

    /// Inspect a demanded definition retained from the input. A visible
    /// nominal record does not authorize concrete demand or layout.
    pub fn get_aggregate(&self, id: AggregateId) -> Option<&jai_semantic_model::AggregateDef> {
        self.demand.contains_aggregate(id).then(|| {
            self.stores
                .aggregates()
                .get(id)
                .map(Arc::as_ref)
                .or_else(|| self.available_nominal_record(id))
        })?
    }

    fn available_nominal_record(
        &self,
        id: AggregateId,
    ) -> Option<&jai_semantic_model::AggregateDef> {
        let index = self
            .available_nominal_records
            .binary_search_by_key(&id, |(id, _)| *id)
            .ok()?;
        Some(self.available_nominal_records[index].1.as_ref())
    }

    pub fn get_type_info(
        &self,
        owner: MetadataOwnerId,
        id: TypeInfoId,
    ) -> Option<&jai_semantic_model::TypeInfo> {
        self.demand
            .contains_type_info(owner, id)
            .then(|| self.type_infos.get(&owner).and_then(|store| store.get(id)))?
    }

    pub fn get_published_type_info(&self, id: TypeInfoId) -> Option<&jai_semantic_model::TypeInfo> {
        self.demand.contains_published_type_info(id).then(|| {
            self.published_type_infos
                .values()
                .find_map(|graph| graph.get(id))
        })?
    }

    pub fn published_type_info_graph(
        &self,
        id: TypeInfoId,
    ) -> Option<&jai_semantic_model::PublishedTypeInfoGraph> {
        self.demand
            .contains_published_type_info(id)
            .then(|| {
                self.published_type_infos
                    .values()
                    .find(|graph| graph.get(id).is_some())
            })?
            .map(Arc::as_ref)
    }

    pub fn published_type_info_graphs(
        &self,
    ) -> impl Iterator<Item = &jai_semantic_model::PublishedTypeInfoGraph> {
        self.published_type_infos.values().map(Arc::as_ref)
    }

    pub fn type_info_generation_inputs(&self) -> &jai_semantic_model::TypeInfoGenerationInputs {
        self.roots.type_info_generation_inputs()
    }

    pub fn roots(&self) -> &FrozenSemanticRoots {
        &self.roots
    }

    pub fn rebuild_with_inputs<I, TI, CI>(
        &self,
        records: &SemanticImageRecords<'_>,
        roots: FrozenSemanticRoots,
        type_infos: TI,
        code_trees: CI,
        functions: I,
    ) -> Result<Self, FrozenSemanticImageError>
    where
        I: IntoIterator,
        I::Item: Borrow<Function>,
        TI: IntoIterator<Item = (MetadataOwnerId, TypeInfoGraph)>,
        CI: IntoIterator<Item = PublishedCodeTree>,
    {
        let mut retained_type_infos = self.type_infos.clone();
        for (owner, graph) in type_infos {
            if let Some(previous) = retained_type_infos.get_mut(&owner) {
                previous.merge(graph).map_err(|conflict| {
                    FrozenSemanticImageError::ConflictingTypeInfoInput { owner, conflict }
                })?;
            } else {
                retained_type_infos.insert(owner, graph);
            }
        }
        let code_trees = self
            .code_graphs
            .values()
            .flat_map(|graph| graph.pins().cloned())
            .chain(code_trees);
        let rebuilt = Self::from_image_records_with_roots(
            records,
            self.target,
            self.execution_owner,
            retained_type_infos,
            code_trees,
            roots,
            functions,
        )?;
        match self.default_allocator {
            Some(allocator) => rebuilt
                .with_default_allocator(allocator.ty, allocator.value)
                .ok_or(FrozenSemanticImageError::MissingConstant(allocator.value)),
            None => Ok(rebuilt),
        }
    }

    pub fn type_info_id_for_type(
        &self,
        owner: MetadataOwnerId,
        source: TypeId,
    ) -> Option<TypeInfoId> {
        // Each retained graph is already restricted to this owner's demand.
        self.type_infos.get(&owner)?.record_of(source, &self.target)
    }

    pub fn type_info_for_type(
        &self,
        owner: MetadataOwnerId,
        source: TypeId,
    ) -> Option<&jai_semantic_model::TypeInfo> {
        self.type_info_id_for_type(owner, source)
            .and_then(|id| self.get_type_info(owner, id))
    }

    pub fn get_code_tree(
        &self,
        owner: MetadataOwnerId,
        version: CodeTreeVersion,
    ) -> Option<&CodeTree> {
        self.demand
            .contains_code_revision(owner, version)
            .then(|| {
                self.code_graphs
                    .get(&(owner, version))?
                    .tree(owner.into(), version)
                    .map(|pin| pin.tree())
            })?
    }

    pub fn get_code(&self, owner: MetadataOwnerId, handle: CodeHandle) -> Option<&CodeTree> {
        let tree = self.get_code_tree(owner, handle.version)?;
        (tree.root == handle.root).then_some(tree)
    }

    pub fn get_code_node(
        &self,
        owner: MetadataOwnerId,
        handle: CodeNodeHandle,
    ) -> Option<&jai_codetree::CodeNode> {
        self.get_code_tree(owner, handle.version)?
            .nodes
            .get(handle.node.0 as usize)
    }

    /// Read-only backing required by layout and backend code. Backend callers
    /// must still use the checked image lookups for demand authorization.
    pub fn types(&self) -> &TypeInterner {
        self.stores.types()
    }

    pub fn constants(&self) -> &ConstantInterner {
        self.stores.constants()
    }

    pub fn records(&self) -> jai_semantic_model::SemanticRecords<'_> {
        self.stores.records()
    }

    pub fn source_stores(&self) -> &SemanticStoresImage {
        &self.stores
    }

    /// Retain the exact sealed semantic input independently of the executable.
    /// This does not extend its demand manifest or grant write authority.
    pub fn source_stores_arc(&self) -> Arc<SemanticStoresImage> {
        Arc::clone(&self.stores)
    }

    pub fn aggregates(&self) -> &AggregateStore {
        self.stores.aggregates()
    }

    pub fn semantic_stores_builder(&self) -> SemanticStoresBuilder {
        SemanticStoresBuilder::from_image(self.source_stores_arc())
    }

    pub fn execution_type_infos(&self) -> Option<&dyn TypeInfoRead> {
        self.type_info_store(self.execution_owner)
    }

    pub fn type_info_store(&self, owner: MetadataOwnerId) -> Option<&dyn TypeInfoRead> {
        self.type_infos
            .get(&owner)
            .map(|graph| graph as &dyn TypeInfoRead)
    }

    pub fn code_graphs(
        &self,
    ) -> &BTreeMap<(MetadataOwnerId, CodeTreeVersion), Arc<CodeGraphImage>> {
        &self.code_graphs
    }

    pub fn matches_universe(&self, universe: SemanticUniverseId) -> bool {
        self.stores.universe_id() == universe
    }

    pub fn matches_target(&self, target: &TargetSpec) -> bool {
        self.target.same_semantics(target)
    }

    pub fn matches_execution_owner(&self, owner: MetadataOwnerId) -> bool {
        self.execution_owner == owner
    }

    pub fn validate_identity(
        &self,
        universe: SemanticUniverseId,
        target: &TargetSpec,
        execution_owner: MetadataOwnerId,
    ) -> Result<(), FrozenSemanticImageError> {
        let image_universe = self.stores.universe_id();
        if image_universe != universe {
            return Err(FrozenSemanticImageError::WrongUniverse {
                expected: image_universe,
                actual: universe,
            });
        }
        if !self.target.same_semantics(target) {
            return Err(FrozenSemanticImageError::WrongTarget);
        }
        if self.execution_owner != execution_owner {
            return Err(FrozenSemanticImageError::WrongExecutionOwner {
                expected: self.execution_owner,
                actual: execution_owner,
            });
        }
        Ok(())
    }

    pub fn matches_backing(
        &self,
        constants: &ConstantInterner,
        types: &TypeInterner,
        aggregates: &AggregateStore,
        target: &TargetSpec,
    ) -> bool {
        std::ptr::eq(self.stores.constants(), constants)
            && std::ptr::eq(self.stores.types(), types)
            && std::ptr::eq(self.stores.aggregates(), aggregates)
            && self.target.same_semantics(target)
    }

    pub fn contains_type_info_store(&self, store: &dyn TypeInfoRead) -> bool {
        self.type_infos
            .values()
            .any(|candidate| std::ptr::addr_eq(candidate as &dyn TypeInfoRead, store))
    }

    /// Authorize a function against this image without consulting live
    /// semantic storage. This is also used when a caller tries to certify a
    /// function that was not part of the image's original function list.
    pub fn authorize_function(
        &self,
        function: &Function,
    ) -> Result<(), Vec<FrozenSemanticImageError>> {
        let resolve_code_graph = |owner, version| {
            self.code_graphs
                .get(&(owner, version))
                .cloned()
                .ok_or(FrozenSemanticImageError::MissingCodeTree { owner, version })
        };
        let records = self.stores.image_records();
        let mut roots = FrozenSemanticRoots::default();
        roots.native_functions = self.roots.native_functions;
        let builder = match DemandBuilder::new(
            &records,
            self.target,
            self.execution_owner,
            &self.type_infos,
            &resolve_code_graph,
            &roots,
            std::iter::once(function),
            None,
        )
        .and_then(|builder| {
            builder.with_available_published_type_info_graphs(
                self.published_type_infos.values().cloned(),
            )
        }) {
            Ok(builder) => builder,
            Err(error) => return Err(vec![error]),
        };
        let requested = match builder.build() {
            Ok(requested) => requested.manifest,
            // A demanded nominal with input backing is not missing. The
            // rebuild attempted to consume a facet intentionally not sealed.
            Err(FrozenSemanticImageError::MissingAggregate(id))
                if self.available_nominal_record(id).is_some() =>
            {
                return Err(vec![FrozenSemanticImageError::UndemandedAggregate(id)]);
            },
            Err(error) => return Err(vec![error]),
        };
        let mut errors = Vec::new();
        errors.extend(
            requested
                .types
                .difference(&self.demand.types)
                .copied()
                .map(FrozenSemanticImageError::UndemandedType),
        );
        errors.extend(
            requested
                .constants
                .difference(&self.demand.constants)
                .copied()
                .map(FrozenSemanticImageError::UndemandedConstant),
        );
        errors.extend(
            requested
                .aggregates
                .iter()
                .filter(|id| {
                    !self.demand.aggregates.contains(id)
                        || (requested.concrete_aggregates.contains(id)
                            && !self.demand.concrete_aggregates.contains(id))
                })
                .copied()
                .map(FrozenSemanticImageError::UndemandedAggregate),
        );
        errors.extend(
            requested
                .type_infos
                .difference(&self.demand.type_infos)
                .copied()
                .map(|(owner, id)| FrozenSemanticImageError::UndemandedTypeInfo { owner, id }),
        );
        errors.extend(
            requested
                .published_type_infos()
                .difference(self.demand.published_type_infos())
                .copied()
                .map(FrozenSemanticImageError::UndemandedPublishedTypeInfo),
        );
        errors.extend(
            requested
                .code_revisions
                .difference(&self.demand.code_revisions)
                .copied()
                .map(
                    |(owner, version)| FrozenSemanticImageError::UndemandedCodeTree {
                        owner,
                        version,
                    },
                ),
        );
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors)
        }
    }

    pub(crate) fn authorization_errors(&self, function: &Function) -> Vec<VerifyError> {
        self.authorize_function(function)
            .err()
            .unwrap_or_default()
            .into_iter()
            .map(|error| frozen_error(function, error))
            .collect()
    }
}

impl jai_semantic_model::TypeInfoByOwner for FrozenSemanticImage {
    fn type_info_store(
        &self,
        owner: MetadataOwnerId,
    ) -> Option<jai_semantic_model::TypeInfoStoreGuard<'_>> {
        self.type_infos
            .get(&owner)
            .map(|graph| jai_semantic_model::TypeInfoStoreGuard::Borrowed(graph))
    }

    fn published_type_info_graph(
        &self,
        id: TypeInfoId,
    ) -> Option<&jai_semantic_model::PublishedTypeInfoGraph> {
        self.published_type_info_graph(id)
    }
}

fn unique_type_info_map(
    values: impl IntoIterator<Item = (MetadataOwnerId, TypeInfoGraph)>,
) -> Result<BTreeMap<MetadataOwnerId, TypeInfoGraph>, FrozenSemanticImageError> {
    let mut result: BTreeMap<MetadataOwnerId, TypeInfoGraph> = BTreeMap::new();
    for (owner, store) in values {
        if store.metadata_owner() != Some(owner) {
            return Err(FrozenSemanticImageError::MetadataOwnerMismatch {
                expected: owner,
                actual: store.metadata_owner(),
            });
        }
        if let Some(previous) = result.get_mut(&owner) {
            previous.merge(store).map_err(|conflict| {
                FrozenSemanticImageError::ConflictingTypeInfoInput { owner, conflict }
            })?;
        } else {
            result.insert(owner, store);
        }
    }
    Ok(result)
}

/// Retain just the owner-local records checked by successful demand closure.
fn select_type_info_records(
    type_infos: &BTreeMap<MetadataOwnerId, TypeInfoGraph>,
    demands: &std::collections::BTreeSet<(MetadataOwnerId, TypeInfoId)>,
) -> BTreeMap<MetadataOwnerId, TypeInfoGraph> {
    // Equal owners are consecutive in the sorted, owner-qualified demand.
    let mut selected_type_infos = BTreeMap::new();
    let mut demanded_infos = demands.iter().copied().peekable();
    while let Some(&(owner, _)) = demanded_infos.peek() {
        let mut ids = std::iter::from_fn(|| {
            demanded_infos
                .next_if(|(candidate, _)| *candidate == owner)
                .map(|(_, id)| id)
        });
        selected_type_infos.insert(owner, type_infos[&owner].select_records(&mut ids));
    }
    selected_type_infos
}

fn unique_code_tree_map(
    values: impl IntoIterator<Item = PublishedCodeTree>,
) -> Result<BTreeMap<(MetadataOwnerId, CodeTreeVersion), PublishedCodeTree>, FrozenSemanticImageError>
{
    let mut result: BTreeMap<_, PublishedCodeTree> = BTreeMap::new();
    for pin in values {
        let owner = pin.owner().into();
        let key = (owner, pin.version());
        if result
            .get(&key)
            .is_some_and(|previous| !previous.same_revision(&pin))
        {
            return Err(FrozenSemanticImageError::ConflictingCodeTreeInput {
                owner,
                version: key.1,
            });
        }
        result.entry(key).or_insert(pin);
    }
    Ok(result)
}
