//! One descriptor issuer per workspace. Executable selections, including
//! their exact Type remaps and constant side effects, are product-local.
use backend::{TypeInfoId, TypeInfoKind};

use super::*;

#[derive(Default)]
pub struct DescriptorPublisher {
    state: Option<Box<DescriptorState>>,
}

pub(crate) struct DescriptorState {
    owner: backend::MetadataOwnerId,
    target: backend::TargetSpec,
    context_fields: usize,
    // Field default values are lowered at use. Keep just their type edges
    // for the rare Context append, not constants with executable targets.
    pub(super) default_types: Vec<(backend::TypeId, backend::TypeId)>,
    pub(super) stores: backend::SemanticStoresBuilder,
    pub(super) nominals: Remap<NominalId, backend::AggregateId>,
    variants: Remap<NominalId, backend::NominalDefinitionIdentity>,
    pub(super) reflection: backend::TypeInfoStore,
    // A backend signature can erase distinctions between clean signatures.
    // Never choose a denotation based on the order in which they appeared.
    clean_types: FxHashMap<backend::TypeId, Option<TypeId>>,
}

impl DescriptorPublisher {
    /// A Type reservation needs its original semantic source, not a read of
    /// descriptor contents. A readable handle additionally proves its issue.
    pub fn retained_type(
        &self,
        source: backend::TypeInfoSource,
        handle: Option<&jai_vm::TypeInfoHandle>,
    ) -> Option<TypeId> {
        let state = self.state.as_ref()?;
        let id = state
            .reflection
            .record_of(source.ty.type_id(), &state.target)?;
        if state.reflection.get(id)?.source != source
            || handle.is_some_and(|handle| {
                handle.id() != id || !handle.authenticates_record(&state.reflection, &state.target)
            })
        {
            return None;
        }
        state.clean_type(source.ty.type_id())
    }

    /// Context can grow after the last CTFE product, before native selection.
    pub fn refresh_context(&mut self, inputs: &LowerInputs<'_>) {
        if let Some(state) = self.state.as_mut()
            && inputs.execution_owner == state.owner
            && inputs.target == state.target
        {
            state.refresh_context(inputs);
        }
    }

    /// A generated initializer may never have had a reflection descriptor.
    /// Resolve its target only in the store that certified the original body.
    pub fn retained_initializer(
        &self,
        certificate: &jai_jir::CertifiedDataReference,
    ) -> Option<TypeId> {
        let state = self.state.as_ref()?;
        let key = certificate.body();
        let jai_jir::ExecutableBodyOrigin::GeneratedInitializer { target, .. } = key.origin else {
            return None;
        };
        let image = certificate.program().image();
        if key.stage != jai_jir::ExecutableStage::CompileTime
            || key.specialization.is_some()
            || image.execution_owner() != state.owner
            || key.universe != state.stores.universe_id()
            || image.source_stores().owner_id() != state.stores.owner_id()
        {
            return None;
        }
        state.clean_type(target)
    }

    /// Resolve a CTFE frame only if it still denotes the published body in
    /// this workspace. The same procedure slot can occur in unrelated images.
    pub fn ctfe_procedure(
        &self,
        inputs: &LowerInputs<'_>,
        key: &jai_jir::ExecutableBodyKey,
    ) -> Option<jai_check::ProcId> {
        let state = self.state.as_ref()?;
        if key.stage != jai_jir::ExecutableStage::CompileTime
            || key.universe != state.stores.universe_id()
            || inputs.execution_owner != state.owner
            || inputs.target != state.target
        {
            return None;
        }
        Some(inputs.published_body(key).ok()?.body.proc)
    }

    /// A missing facet can park preparation anywhere, even between reservation
    /// and completion. Only the unpublished suffix may be discarded.
    pub(crate) fn prepare<T>(
        &mut self,
        inputs: &LowerInputs<'_>,
        lower: impl FnOnce(&mut DescriptorState) -> Result<T>,
    ) -> Result<T> {
        let fields = inputs.facts.context_extensions().len();
        let state = self.state.get_or_insert_with(|| {
            Box::new(DescriptorState {
                owner: inputs.execution_owner,
                target: inputs.target,
                context_fields: fields,
                default_types: Vec::new(),
                stores: backend::SemanticStoreOwner::new().snapshot().builder(),
                nominals: Remap::default(),
                variants: Remap::default(),
                reflection: backend::TypeInfoStore::new(),
                clean_types: FxHashMap::default(),
            })
        });
        if state.owner != inputs.execution_owner || state.target != inputs.target {
            return Err(LowerError::InvalidInput(
                "descriptor publisher belongs to a different workspace or target",
            ));
        }
        state.refresh_context(inputs);
        let values = state.stores.checkpoint_value_records();
        let aggregates = state.stores.aggregates.len();
        let records = state.reflection.len();
        let defaults = state.default_types.len();
        let result = lower(state);
        if result.is_err() {
            state.reflection.truncate(records);
            state.default_types.truncate(defaults);
            if state.stores.aggregates.len() != aggregates {
                state
                    .nominals
                    .0
                    .retain(|(_, id)| (id.0 as usize) < aggregates);
                state.stores.aggregates.truncate(aggregates);
            }
            state.stores.rollback_value_records(values);
        }
        result
    }
}

// Only native products retaining a declaration-specific or symbolic record
// need this reverse walk. Each reached record stores one predecessor, including
// its edge position, never a cloned path or a workspace-wide permanent index.
pub(super) type DescriptorPaths = FxHashMap<TypeInfoId, (TypeInfoId, usize)>;

impl DescriptorState {
    fn descriptor_paths(&self) -> DescriptorPaths {
        let mut paths = DescriptorPaths::default();
        let mut pending = std::collections::VecDeque::new();
        for info in self.reflection.iter() {
            let ty = info.source.ty.type_id();
            if info.kind == TypeInfoKind::Struct
                && self.clean_type(ty).is_some()
                && self.reflection.record_of(ty, &self.target) == Some(info.id)
            {
                pending.push_back(info);
            }
        }
        // Issuance order and edge order give a stable shortest path. Never
        // cross a stale/ambiguous record or detour via another clean root.
        while let Some(parent) = pending.pop_front() {
            for (edge, id) in parent.data.referenced_type_infos().enumerate() {
                let child = self.reflection.get(id).expect("issued descriptor edge");
                let ty = child.source.ty.type_id();
                if let Some(clean) = self.clean_types.get(&ty)
                    && (clean.is_none() || self.reflection.record_of(ty, &self.target) == Some(id))
                {
                    continue;
                }
                if let std::collections::hash_map::Entry::Vacant(slot) = paths.entry(id) {
                    slot.insert((parent.id, edge));
                    pending.push_back(child);
                }
            }
        }
        paths
    }
}

impl Bridge<'_, '_> {
    /// A native product has a fresh descriptor store. Reissue canonical
    /// Types directly. For a declaration or symbolic child, reflect the clean
    /// owner and follow its ordered edges, not a possibly shared signature.
    pub(crate) fn bind_metadata(
        &mut self,
        source: backend::TypeInfoSource,
        handle: Option<&jai_vm::TypeInfoHandle>,
    ) -> Result<()> {
        let unavailable = || {
            unsupported(
                "retaining a superseded or ambiguous type descriptor; save the value after finalizing its layout",
            )
        };
        let publisher = self
            .inputs
            .facts
            .descriptor_publisher()
            .ok_or_else(unavailable)?;
        let key = handle.map_or(jai_vm::RetainedMetadata::Pending(source), |record| {
            jai_vm::RetainedMetadata::Issued(source, record.id())
        });
        let target = if let Some(ty) = publisher.retained_type(source, handle) {
            self.reflect(ty)?
        } else {
            let state = publisher.state.as_ref().ok_or_else(unavailable)?;
            let handle = handle.ok_or_else(unavailable)?;
            if !handle.authenticates_record(&state.reflection, &state.target)
                || handle
                    .local_record()
                    .is_none_or(|record| record.source != source)
            {
                return Err(unavailable());
            }
            let paths = self
                .retained_paths
                .get_or_insert_with(|| Box::new(state.descriptor_paths()));
            let mut steps = Vec::new();
            let mut current = handle.id();
            while let Some(&(parent, edge)) = paths.get(&current) {
                steps.push((
                    edge,
                    state
                        .reflection
                        .get(current)
                        .expect("issued descriptor")
                        .kind,
                ));
                current = parent;
            }
            if steps.is_empty() {
                return Err(unavailable());
            }
            let owner = state.reflection.get(current).expect("issued owner");
            let mut id = self.reflect(
                state
                    .clean_type(owner.source.ty.type_id())
                    .ok_or_else(unavailable)?,
            )?;
            for (edge, kind) in steps.into_iter().rev() {
                let records = &self.issuer.reflection;
                let parent = records.get(id).expect("reflected owner");
                id = parent
                    .data
                    .referenced_type_infos()
                    .nth(edge)
                    .ok_or_else(unavailable)?;
                if records.get(id).is_none_or(|child| child.kind != kind) {
                    return Err(unavailable());
                }
            }
            id
        };
        self.retained_descriptors.insert(key, target);
        Ok(())
    }
}

impl DescriptorState {
    pub(crate) fn publish_types(&mut self, selected: Vec<(backend::TypeId, TypeId)>) {
        for (lowered, clean) in selected {
            let slot = self.clean_types.entry(lowered).or_insert(Some(clean));
            if *slot != Some(clean) {
                *slot = None;
            }
        }
    }

    pub(crate) fn clean_type(&self, target: backend::TypeId) -> Option<TypeId> {
        self.clean_types.get(&target).copied().flatten()
    }

    fn refresh_context(&mut self, inputs: &LowerInputs<'_>) {
        let fields = inputs.facts.context_extensions().len();
        if self.context_fields != fields {
            if let Some(ty) = inputs.facts.abi_type(AbiType::Context)
                && let TypeView::Nominal(ctx) = inputs.pool.type_view(ty)
            {
                self.invalidate_context(ctx);
            }
            self.context_fields = fields;
        }
    }

    pub(super) fn variant(&mut self, nominal: NominalId) -> backend::NominalDefinitionIdentity {
        if let Some(id) = self.variants.get(nominal) {
            return id;
        }
        let id = backend::NominalDefinitionIdentity::fresh_private();
        self.variants.insert(nominal, id);
        id
    }

    /// A Context append changes even types that have not yet been reflected.
    /// Reissue affected declarations; already published records remain intact.
    fn invalidate_context(&mut self, ctx: NominalId) {
        let Some(old) = self.nominals.get(ctx) else {
            return;
        };
        let mut users = FxHashMap::<_, Vec<_>>::default();
        let mut pending = Vec::new();
        for &(parent, child) in &self.default_types {
            users.entry(child).or_default().push(parent);
        }
        for (ty, record) in self.stores.types.iter() {
            let mut add = |child| users.entry(child).or_default().push(ty);
            record.for_each_direct_type_child(&mut add);
            if let backend::Type::Aggregate { definition, .. } = record {
                if *definition == old {
                    pending.push(ty);
                }
                if let Some(row) = self.stores.aggregates.get(*definition) {
                    let mut edges = Vec::new();
                    row.visit_metadata_inputs(|edge| edges.push(edge));
                    let mut seen = FxHashSet::default();
                    while let Some(edge) = edges.pop() {
                        match edge {
                            backend::ConstantReference::Type(child) => add(child),
                            backend::ConstantReference::Constant(id) if seen.insert(id) => {
                                let value = self
                                    .stores
                                    .constants
                                    .get(id)
                                    .expect("issued member constant");
                                if let backend::ConstantValue::TypeInfo { owner, id } = value
                                    && *owner == self.owner
                                {
                                    let info =
                                        self.reflection.get(*id).expect("issued member descriptor");
                                    add(info.source.ty.type_id());
                                }
                                value.visit_semantic_references(|edge| edges.push(edge));
                            },
                            backend::ConstantReference::Constant(_) => {},
                        }
                    }
                }
            }
        }
        // Template arguments need not appear in the storage type. The issued
        // receipt also covers reflected constants such as `Token(#Context)`'s
        // specified parameters, including Type values nested inside packs.
        for info in self.reflection.iter() {
            let receipt = self
                .reflection
                .semantic_receipt(info.id, &self.target)
                .expect("issued descriptor has a semantic receipt");
            let parent = info.source.ty.type_id();
            if receipt.aggregates().iter().any(|(id, _)| *id == old) {
                pending.push(parent);
                continue;
            }
            // A parameter may itself go stale through a field default lowered
            // at use. Its Type is in this receipt, but the default is not.
            for &(child, _) in receipt.types() {
                if child != parent {
                    users.entry(child).or_default().push(parent);
                }
            }
        }
        let mut stale = FxHashSet::default();
        let mut nominals = FxHashSet::default();
        while let Some(ty) = pending.pop() {
            if stale.insert(ty) {
                if let Some(backend::Type::Aggregate { definition, .. }) = self.stores.types.get(ty)
                {
                    nominals.insert(*definition);
                }
                pending.extend(users.remove(&ty).unwrap_or_default());
            }
        }
        // Old descriptors remain readable in their original product but their
        // interior offsets cannot be applied to a newly laid out Context.
        self.default_types
            .retain(|(parent, _)| !stale.contains(parent));
        for ty in stale {
            // Distinguish superseded clean types from symbolic nodes which
            // have never had a clean denotation.
            if let Some(slot) = self.clean_types.get_mut(&ty) {
                *slot = None;
            }
        }
        self.nominals.0.retain(|(_, id)| !nominals.contains(id));
    }
}
