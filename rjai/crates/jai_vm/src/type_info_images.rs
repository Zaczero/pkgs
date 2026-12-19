//! Process-local Type_Info images for TYPECHECKED procedure headers and live
//! CodeTree `Code_Node.type` stamps.
//!
//! Sema stamps `type_info_id` as a reference into the existing TypeInfoStore
//! image. Nested workspace metaprograms receive that id inside compiler messages and must
//! resolve it while their own CompileTimeJob holds a *different* store snapshot
//! taken before the target was analysed. Live CodeTree nodes use the same
//! published id when their expression type is known at capture; unknown stays
//! `None` rather than inventing layout from a name or syntax form alone.
//!
//! This table is not a second encoding of Type_Info: it is the same
//! `TypeInfo` graph the store already built, published under a distinct typed id
//! so the consumer can materialize `Value::TypeInfo(id)` without inventing
//! layout from a procedure name.

mod closure;
mod remap;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, OnceLock};

use closure::{collect_reachable, graph_is_complete};
#[cfg(test)]
use jai_semantic_model::TypeInfoStore;
use jai_semantic_model::{
    ConstId, ConstantInterner, ConstantValue, PublishedTypeInfoGraph, SemanticStoresImage,
    SemanticTypeReceipt, TargetSpec, TypeInfo, TypeInfoConstant, TypeInfoData, TypeInfoId,
    TypeInfoStoreIdentity,
};
use remap::{remap_constant, remap_data};

use crate::TypeInfoHandle;

pub fn is_type_info_image_id(id: TypeInfoId) -> bool {
    id.is_published_image()
}

struct ImageRegistry {
    infos: BTreeMap<TypeInfoId, TypeInfo>,
    constants: BTreeMap<ConstId, ConstantValue>,
    generation_inputs: BTreeMap<TypeInfoId, jai_semantic_model::TypeInfoGenerationInputs>,
    next_constant: Option<ConstId>,
    sources: BTreeMap<usize, PublishedSource>,
    origins: BTreeMap<TypeInfoId, (usize, TypeInfoId)>,
    constant_origins: BTreeMap<ConstId, (usize, ConstId)>,
}

struct PublishedSource {
    identity: Arc<TypeInfoStoreIdentity>,
    local_to_published: BTreeMap<TypeInfoId, TypeInfoId>,
    local_constants_to_published: BTreeMap<ConstId, ConstId>,
    local_infos: BTreeMap<TypeInfoId, TypeInfo>,
    local_receipts: BTreeMap<TypeInfoId, SemanticTypeReceipt>,
}

impl ImageRegistry {
    fn new() -> Self {
        Self {
            infos: BTreeMap::new(),
            constants: BTreeMap::new(),
            generation_inputs: BTreeMap::new(),
            next_constant: Some(ConstId::PublishedImage(0)),
            sources: BTreeMap::new(),
            origins: BTreeMap::new(),
            constant_origins: BTreeMap::new(),
        }
    }
}

/// A runtime Type value retains its semantic identity and reflection
/// graph from one immutable semantic store image.
#[derive(Clone, Debug)]
pub struct OwnedTypeValue {
    meaning: crate::RetainedTypeValue,
    receipt: SemanticTypeReceipt,
    root: TypeInfoId,
    graph: Arc<PublishedTypeInfoGraph>,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum OwnedTypeValueError {
    #[error("Type_Info metadata is unavailable")]
    MissingTypeInfo(TypeInfoId),
    #[error("Type_Info reflection metadata is incomplete")]
    IncompleteTypeInfo(TypeInfoId),
    #[error("Type_Info metadata has no semantic producer receipt")]
    MissingProducerReceipt(TypeInfoId),
    #[error("Type_Info metadata does not belong to its source semantic image")]
    SourceDoesNotOwnType(TypeInfoId),
}

impl OwnedTypeValue {
    /// Select a root from an authenticated message's retained producer graph.
    pub fn from_published_graph(
        graph: Arc<PublishedTypeInfoGraph>,
        root: TypeInfoId,
    ) -> Result<Self, OwnedTypeValueError> {
        let source = graph.source_data().stores().clone();
        let info = graph
            .get(root)
            .ok_or(OwnedTypeValueError::MissingTypeInfo(root))?;
        let receipt = graph
            .source_receipt(root)
            .ok_or(OwnedTypeValueError::MissingProducerReceipt(root))?
            .clone();
        if receipt.root_type() != info.source.ty.type_id()
            || receipt.owner_id() != info.source.ty.owner()
            || !receipt.authenticates_stores(&source)
        {
            return Err(OwnedTypeValueError::SourceDoesNotOwnType(root));
        }
        let target = info.source.target;
        for record in graph.infos() {
            if record
                .data
                .referenced_type_infos()
                .any(|child| graph.get(child).is_none())
            {
                return Err(OwnedTypeValueError::IncompleteTypeInfo(record.id));
            }
        }
        Ok(Self {
            meaning: crate::RetainedTypeValue::select(&source, receipt.root_type(), &target)
                .map_err(|_| OwnedTypeValueError::SourceDoesNotOwnType(root))?,
            receipt,
            root,
            graph,
        })
    }

    /// Retain a complete Type_Info graph together with its immutable producer stores.
    pub fn publish(
        source: SemanticStoresImage,
        store: &dyn jai_semantic_model::TypeInfoRead,
        root: TypeInfoId,
        target: &TargetSpec,
    ) -> Result<Self, OwnedTypeValueError> {
        let info = store
            .get(root)
            .ok_or(OwnedTypeValueError::MissingTypeInfo(root))?;
        let described = source
            .records()
            .resolve_type_reference(info.source.ty)
            .filter(|_| info.source.target.same_semantics(target))
            .ok_or(OwnedTypeValueError::SourceDoesNotOwnType(root))?;
        if store.record_of(described, target) != Some(root) {
            return Err(OwnedTypeValueError::MissingTypeInfo(root));
        }
        let receipt = store
            .semantic_receipt(root, target)
            .cloned()
            .ok_or(OwnedTypeValueError::MissingProducerReceipt(root))?;
        if receipt.root_type() != described || !receipt.authenticates_stores(&source) {
            return Err(OwnedTypeValueError::SourceDoesNotOwnType(root));
        }
        let published = publish_type_info_image(store, source.constants(), root)
            .ok_or(OwnedTypeValueError::IncompleteTypeInfo(root))?;
        let graph = lookup_type_info_image_graph(published)
            .ok_or(OwnedTypeValueError::IncompleteTypeInfo(published))?;
        let published_root = graph
            .get(published)
            .ok_or(OwnedTypeValueError::IncompleteTypeInfo(published))?;
        if published_root.source != info.source {
            return Err(OwnedTypeValueError::IncompleteTypeInfo(published));
        }
        Ok(Self {
            meaning: crate::RetainedTypeValue::select(&source, described, target)
                .map_err(|_| OwnedTypeValueError::SourceDoesNotOwnType(root))?,
            receipt,
            root: published,
            graph: Arc::new(graph),
        })
    }

    pub fn described_type(&self) -> jai_semantic_model::TypeId {
        self.receipt.root_type()
    }

    pub fn source_stores(&self) -> &SemanticStoresImage {
        self.meaning.source_stores()
    }

    /// The original Type meaning, without requiring consumers to traverse the
    /// reflection graph this stronger capability also retains.
    pub fn type_value(&self) -> &crate::RetainedTypeValue {
        &self.meaning
    }

    pub fn reflection_graph(&self) -> &PublishedTypeInfoGraph {
        &self.graph
    }

    pub fn retain_reflection_graph(&self) -> Arc<PublishedTypeInfoGraph> {
        Arc::clone(&self.graph)
    }

    pub fn receipt(&self) -> &SemanticTypeReceipt {
        &self.receipt
    }

    pub fn universe_id(&self) -> jai_semantic_model::SemanticUniverseId {
        self.meaning.universe_id()
    }

    pub fn target(&self) -> &TargetSpec {
        self.meaning.target()
    }

    pub fn authenticates(&self, owner: &jai_semantic_model::SemanticStoreOwner) -> bool {
        self.receipt.authenticates(owner)
    }

    pub(crate) fn root(&self) -> TypeInfoId {
        self.root
    }

    pub(crate) fn for_root(&self, root: TypeInfoId) -> Option<Self> {
        let info = self.graph.get(root)?;
        Some(Self {
            meaning: crate::RetainedTypeValue::select(
                self.source_stores(),
                info.source.ty.type_id(),
                &info.source.target,
            )
            .ok()?,
            receipt: self.graph.source_receipt(root)?.clone(),
            root,
            graph: Arc::clone(&self.graph),
        })
    }
}

fn registry() -> &'static Mutex<ImageRegistry> {
    static REGISTRY: OnceLock<Mutex<ImageRegistry>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(ImageRegistry::new()))
}

/// Placement needs the producer proof, not another copy of the reachable graph.
pub(crate) fn published_receipt(id: TypeInfoId) -> Option<SemanticTypeReceipt> {
    let registry = jai_ffi::lock_preserving_errno(registry()).ok()?;
    let (source, local) = registry.origins.get(&id)?;
    registry
        .sources
        .get(source)?
        .local_receipts
        .get(local)
        .cloned()
}

fn collect_published_type_info(
    registry: &ImageRegistry,
    id: TypeInfoId,
    infos: &mut BTreeSet<TypeInfoId>,
    constants: &mut BTreeSet<ConstId>,
) -> Option<()> {
    if !infos.insert(id) {
        return Some(());
    }
    let source = registry.sources.get(&registry.origins.get(&id)?.0)?;
    let info = registry.infos.get(&id)?;
    let source_owner = info.source.ty.owner();
    let target = &info.source.target;
    for reference in info.data.referenced_type_infos() {
        collect_published_type_info(registry, reference, infos, constants)?;
    }
    match &info.data {
        TypeInfoData::Struct {
            constant_storage,
            tagged_union_bindings,
            ..
        } => {
            for (_, constant) in tagged_union_bindings {
                collect_published_constant(
                    registry,
                    source,
                    source_owner,
                    target,
                    *constant,
                    infos,
                    constants,
                )?;
            }
            for entry in constant_storage {
                match &entry.value {
                    TypeInfoConstant::Type(ty) => {
                        collect_published_type_info(registry, *ty, infos, constants)?;
                    },
                    TypeInfoConstant::Value(value) => {
                        collect_published_constant_value(
                            registry,
                            source,
                            source_owner,
                            target,
                            value,
                            infos,
                            constants,
                        )?;
                    },
                }
            }
        },
        TypeInfoData::Enum { values, .. } => {
            for value in values {
                collect_published_constant_value(
                    registry,
                    source,
                    source_owner,
                    target,
                    value,
                    infos,
                    constants,
                )?;
            }
        },
        _ => {},
    }
    Some(())
}

fn collect_published_constant(
    registry: &ImageRegistry,
    source: &PublishedSource,
    source_owner: jai_semantic_model::SemanticStoreOwnerId,
    target: &TargetSpec,
    id: ConstId,
    infos: &mut BTreeSet<TypeInfoId>,
    constants: &mut BTreeSet<ConstId>,
) -> Option<()> {
    if !constants.insert(id) {
        return Some(());
    }
    let value = registry.constants.get(&id)?;
    collect_published_constant_value(
        registry,
        source,
        source_owner,
        target,
        value,
        infos,
        constants,
    )
}

fn collect_published_constant_value(
    registry: &ImageRegistry,
    source: &PublishedSource,
    source_owner: jai_semantic_model::SemanticStoreOwnerId,
    target: &TargetSpec,
    value: &ConstantValue,
    infos: &mut BTreeSet<TypeInfoId>,
    constants: &mut BTreeSet<ConstId>,
) -> Option<()> {
    if let ConstantValue::TypeInfo { id, .. } = value {
        collect_published_type_info(registry, *id, infos, constants)?
    }
    if let ConstantValue::Any { witness, .. } = value {
        let mut candidates = source
            .local_infos
            .iter()
            .filter_map(|(local, info)| {
                (info.is_canonical
                    && info.source.ty.owner() == source_owner
                    && info.source.ty.type_id() == *witness
                    && info.source.target.same_semantics(target))
                .then(|| source.local_to_published.get(local).copied())
                .flatten()
            })
            .collect::<BTreeSet<_>>()
            .into_iter();
        let witness = candidates.next()?;
        if candidates.next().is_some() {
            return None;
        }
        collect_published_type_info(registry, witness, infos, constants)?;
    }
    for child in value.child_constants() {
        collect_published_constant(
            registry,
            source,
            source_owner,
            target,
            child,
            infos,
            constants,
        )?;
    }
    Some(())
}

/// Next free published id. Local store ids are not unique across scratch
/// stores (each starts at 0), so allocate this in the distinct published-image
/// identity space. Refusing at exhaustion is required because image handles
/// remain valid for the lifetime of the process.
fn next_published_id(registry: &ImageRegistry) -> Option<TypeInfoId> {
    let next = match registry
        .infos
        .keys()
        .filter_map(|id| id.published_image_index())
        .next_back()
    {
        Some(id) => id.checked_add(1)?,
        None => 0,
    };
    Some(TypeInfoId::PublishedImage(next))
}

/// Publish the Type_Info image for `root` (and its reachable graph) so a
/// TYPECHECKED consumer can resolve `Value::TypeInfo` without the producer store.
///
/// Returns a process-unique published-image id. Local store ids are not reused
/// as published keys — scratch stores all start at 0, and stamping every
/// declaration would otherwise overwrite earlier images.
pub fn publish_type_info_image(
    store: &dyn jai_semantic_model::TypeInfoRead,
    constants: &ConstantInterner,
    root: TypeInfoId,
) -> Option<TypeInfoId> {
    let root_info = store.get(root)?;
    let target = root_info.source.target;
    let source_owner = root_info.source.ty.owner();
    let source_identity = store.identity();
    let mut reachable = BTreeSet::new();
    let mut reachable_constants = BTreeSet::new();
    collect_reachable(
        store,
        root,
        &mut reachable,
        constants,
        &mut reachable_constants,
    );
    reachable.insert(root);
    if !graph_is_complete(
        store,
        constants,
        &reachable,
        &reachable_constants,
        source_owner,
        &target,
    ) {
        return None;
    }
    let mut registry = jai_ffi::lock_preserving_errno(registry()).ok()?;
    publish_complete_graph(
        &mut registry,
        store,
        constants,
        root,
        &reachable,
        &reachable_constants,
        source_identity,
    )
}

fn publish_complete_graph(
    registry: &mut ImageRegistry,
    store: &dyn jai_semantic_model::TypeInfoRead,
    constants: &ConstantInterner,
    root: TypeInfoId,
    reachable: &BTreeSet<TypeInfoId>,
    reachable_constants: &BTreeSet<ConstId>,
    source_identity: Arc<TypeInfoStoreIdentity>,
) -> Option<TypeInfoId> {
    let source_key = Arc::as_ptr(&source_identity) as usize;
    let existing_source = registry.sources.get(&source_key);
    if existing_source.is_some_and(|source| !Arc::ptr_eq(&source.identity, &source_identity)) {
        return None;
    }

    // A source-local Type_Info id keeps its published identity across
    // later overlapping publications from the same store.
    let mut type_map = BTreeMap::new();
    let mut missing_types = Vec::new();
    for local in reachable {
        if let Some(published) =
            existing_source.and_then(|source| source.local_to_published.get(local))
        {
            if published.published_image_index().is_none()
                || !registry.infos.contains_key(published)
            {
                return None;
            }
            type_map.insert(*local, *published);
        } else {
            missing_types.push(*local);
        }
    }
    let mut next_published = if missing_types.is_empty() {
        None
    } else {
        Some(next_published_id(registry)?)
    };
    let mut new_type_mappings = Vec::with_capacity(missing_types.len());
    for (index, local) in missing_types.iter().copied().enumerate() {
        let published = next_published?;
        type_map.insert(local, published);
        new_type_mappings.push((local, published));
        next_published = published
            .published_image_index()?
            .checked_add(1)
            .map(TypeInfoId::PublishedImage);
        if index + 1 < missing_types.len() && next_published.is_none() {
            return None;
        }
    }

    let mut constant_map = BTreeMap::new();
    let mut missing_constants = Vec::new();
    // Overlapping roots from one source preserve shared constant IDs,
    // just as they preserve shared Type_Info IDs.
    for local in reachable_constants {
        if let Some(published) =
            existing_source.and_then(|source| source.local_constants_to_published.get(local))
        {
            if published.published_image_index().is_none()
                || !registry.constants.contains_key(published)
            {
                return None;
            }
            constant_map.insert(*local, *published);
        } else {
            missing_constants.push(*local);
        }
    }
    let mut next_constant = registry.next_constant;
    let mut new_constant_mappings = Vec::with_capacity(missing_constants.len());
    for local in missing_constants {
        let published = next_constant?;
        let next_index = published.published_image_index()?.checked_add(1);
        constant_map.insert(local, published);
        new_constant_mappings.push((local, published));
        next_constant = next_index.map(ConstId::PublishedImage);
    }

    let mut source_infos = BTreeMap::new();
    let mut source_receipts = BTreeMap::new();
    for local in reachable {
        let info = store.get(*local)?.clone();
        let receipt = store.semantic_receipt(*local, &info.source.target)?.clone();
        if receipt.root_type() != info.source.ty.type_id()
            || receipt.owner_id() != info.source.ty.owner()
            || existing_source
                .and_then(|source| source.local_infos.get(local))
                .is_some_and(|previous| previous != &info)
            || existing_source
                .and_then(|source| source.local_receipts.get(local))
                .is_some_and(|previous| {
                    !previous.compatible_facts(&receipt) && !receipt.compatible_facts(previous)
                })
        {
            return None;
        }
        source_infos.insert(*local, info);
        source_receipts.insert(*local, receipt);
    }

    // Reused rows must still describe the supplied complete graph. This catches
    // divergent clones without replacing a previously published identity.
    let mut published_constants = Vec::with_capacity(new_constant_mappings.len());
    for local in reachable_constants {
        let published = constant_map.get(local).copied()?;
        let value = remap_constant(constants.get(*local)?, &type_map, &constant_map);
        if existing_source
            .and_then(|source| source.local_constants_to_published.get(local))
            .is_some()
        {
            if registry.constants.get(&published) != Some(&value) {
                return None;
            }
        } else {
            published_constants.push((published, value));
        }
    }

    let mut published_infos = Vec::with_capacity(new_type_mappings.len());
    let mut published_generation_inputs = Vec::new();
    for local in reachable {
        let published = type_map.get(local).copied()?;
        let info = store.get(*local)?;
        let mut published_info = info.clone();
        published_info.id = published;
        published_info.data = remap_data(&info.data, &type_map, &constant_map);
        if existing_source
            .and_then(|source| source.local_to_published.get(local))
            .is_some()
        {
            if registry.infos.get(&published) != Some(&published_info) {
                return None;
            }
        } else {
            published_infos.push((published, published_info));
        }
        if let Some(inputs) = store.generation_inputs(*local) {
            if let Some(previous) = registry.generation_inputs.get(&published) {
                // A later consumer can select the same immutable value records
                // from a newer image revision. Validate the producer proofs and
                // selected results, but keep the first published graph intact.
                let mut compatible = previous.clone();
                compatible.merge(inputs.clone()).ok()?;
            } else {
                published_generation_inputs.push((published, inputs.clone()));
            }
        }
    }

    let published_root = type_map.get(&root).copied()?;
    for (published, value) in published_constants {
        registry.constants.insert(published, value);
    }
    for (published, info) in published_infos {
        registry.infos.insert(published, info);
    }
    for (published, inputs) in published_generation_inputs {
        registry.generation_inputs.insert(published, inputs);
    }
    registry.next_constant = next_constant;
    let source = registry
        .sources
        .entry(source_key)
        .or_insert_with(|| PublishedSource {
            identity: source_identity,
            local_to_published: BTreeMap::new(),
            local_constants_to_published: BTreeMap::new(),
            local_infos: BTreeMap::new(),
            local_receipts: BTreeMap::new(),
        });
    for (local, published) in new_type_mappings {
        source.local_to_published.insert(local, published);
        registry.origins.insert(published, (source_key, local));
    }
    for (local, info) in source_infos {
        source.local_infos.entry(local).or_insert(info);
    }
    for (local, receipt) in source_receipts {
        source.local_receipts.entry(local).or_insert(receipt);
    }
    for (local, published) in new_constant_mappings {
        source.local_constants_to_published.insert(local, published);
        registry
            .constant_origins
            .insert(published, (source_key, local));
    }
    Some(published_root)
}

pub fn lookup_type_info_image(id: TypeInfoId) -> Option<TypeInfo> {
    jai_ffi::lock_preserving_errno(registry())
        .ok()?
        .infos
        .get(&id)
        .cloned()
}

/// The closed published graph needed to emit one reflected Type_Info pointer.
pub fn lookup_type_info_image_graph(root: TypeInfoId) -> Option<PublishedTypeInfoGraph> {
    let registry = jai_ffi::lock_preserving_errno(registry()).ok()?;
    let mut infos = BTreeSet::new();
    let mut constants = BTreeSet::new();
    collect_published_type_info(&registry, root, &mut infos, &mut constants)?;
    let (source_key, _) = registry.origins.get(&root)?;
    let source = registry.sources.get(source_key)?;
    let source_constant_ids = constants
        .iter()
        .map(|published| {
            let (key, local) = registry.constant_origins.get(published)?;
            (key == source_key).then_some((*published, *local))
        })
        .collect::<Option<BTreeMap<_, _>>>()?;
    let identity_constant_map = source_constant_ids.values().map(|id| (*id, *id)).collect();
    let mut encoding_infos = BTreeMap::new();
    let mut source_receipts = BTreeMap::new();
    for published in &infos {
        let (key, local) = registry.origins.get(published)?;
        if key != source_key {
            return None;
        }
        let mut info = source.local_infos.get(local)?.clone();
        info.id = *published;
        info.data = remap_data(
            &info.data,
            &source.local_to_published,
            &identity_constant_map,
        );
        source_receipts.insert(*published, source.local_receipts.get(local)?.clone());
        encoding_infos.insert(*published, info);
    }
    let generation_inputs = infos
        .iter()
        .filter_map(|id| {
            registry
                .generation_inputs
                .get(id)
                .cloned()
                .map(|inputs| (*id, inputs))
        })
        .collect();
    let infos = infos
        .into_iter()
        .map(|id| registry.infos.get(&id).cloned())
        .collect::<Option<Vec<_>>>()?;
    let constants = constants
        .into_iter()
        .map(|id| Some((id, registry.constants.get(&id)?.clone())))
        .collect::<Option<BTreeMap<_, _>>>()?;
    PublishedTypeInfoGraph::new(
        root,
        infos,
        constants,
        source_receipts,
        generation_inputs,
        encoding_infos,
        source_constant_ids,
    )
    .ok()
}

pub fn lookup_type_info_image_constant(id: ConstId) -> Option<ConstantValue> {
    jai_ffi::lock_preserving_errno(registry())
        .ok()?
        .constants
        .get(&id)
        .cloned()
}

pub fn lookup_type_info_handle(id: TypeInfoId) -> Option<TypeInfoHandle> {
    if !id.is_published_image() || lookup_type_info_image(id).is_none() {
        return None;
    }
    Some(TypeInfoHandle::image(id))
}

#[cfg(test)]
mod tests;
