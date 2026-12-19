//! Owner-keyed lookup of TypeInfo stores across metadata owners.

use std::cell::Ref;
use std::collections::BTreeMap;
use std::ops::Deref;
use std::sync::Arc;

use super::{
    TypeInfo, TypeInfoError, TypeInfoGenerationInputs, TypeInfoGraph, TypeInfoId, TypeInfoStore,
    TypeInfoStoreIdentity,
};
use crate::{MetadataOwnerId, SemanticTypeReceipt, TargetSpec, TypeId};

/// Read-only reflection access shared by live owners and retained record graphs.
pub trait TypeInfoRead: std::fmt::Debug + TypeInfoByOwner {
    fn identity(&self) -> Arc<TypeInfoStoreIdentity>;
    fn metadata_owner(&self) -> Option<MetadataOwnerId>;
    fn get(&self, id: TypeInfoId) -> Option<&TypeInfo>;
    fn iter(&self) -> Box<dyn Iterator<Item = &TypeInfo> + '_>;
    fn semantic_receipt(&self, id: TypeInfoId, target: &TargetSpec)
    -> Option<&SemanticTypeReceipt>;
    fn generation_inputs(&self, id: TypeInfoId) -> Option<&TypeInfoGenerationInputs>;

    /// Copy the requested records and their available receipts and generation inputs.
    /// Missing records are not synthesized; callers needing a complete graph must
    /// supply its dependency closure.
    fn select_records(&self, ids: &mut dyn Iterator<Item = TypeInfoId>) -> TypeInfoGraph {
        let mut graph = TypeInfoGraph {
            identity: self.identity(),
            metadata_owner: self.metadata_owner(),
            infos: BTreeMap::new(),
            source_index: Default::default(),
            semantic_receipts: BTreeMap::new(),
            generation_inputs: BTreeMap::new(),
        };
        for id in ids {
            if let Some(info) = self.get(id) {
                graph.infos.insert(id, info.clone());
                let target = info.source.target;
                if let Some(receipt) = self.semantic_receipt(id, &target) {
                    graph
                        .semantic_receipts
                        .insert((id, target), receipt.clone());
                }
            }
            if let Some(inputs) = self.generation_inputs(id) {
                graph.generation_inputs.insert(id, inputs.clone());
            }
        }
        graph
    }

    fn capture_graph(&self, root: TypeInfoId) -> Arc<TypeInfoGraph> {
        let mut ids = std::collections::BTreeSet::new();
        let mut pending = vec![root];
        while let Some(id) = pending.pop() {
            if ids.insert(id)
                && let Some(info) = self.get(id)
            {
                pending.extend(info.data.referenced_type_infos());
            }
        }
        Arc::new(self.select_records(&mut ids.into_iter()))
    }

    fn find_source_type(&self, source_type: TypeId) -> Option<TypeInfoId> {
        self.iter()
            .filter(|info| info.is_canonical && info.source.ty.type_id() == source_type)
            .map(|info| info.id)
            .min()
    }

    fn record_of(&self, source_type: TypeId, target: &TargetSpec) -> Option<TypeInfoId> {
        self.iter()
            .find(|info| {
                info.is_canonical
                    && info.source.ty.type_id() == source_type
                    && info.source.target == *target
            })
            .map(|info| info.id)
    }

    fn verify_record(&self, id: TypeInfoId) -> Result<(), TypeInfoError> {
        let info = self.get(id).ok_or(TypeInfoError::MissingRecord(id))?;
        if info.id != id {
            return Err(TypeInfoError::NonCanonicalId {
                expected: id,
                actual: info.id,
            });
        }
        if info.align == 0 || !info.align.is_power_of_two() {
            return Err(TypeInfoError::InvalidAlignment {
                id,
                align: info.align,
            });
        }
        for reference in info.data.referenced_type_infos() {
            if self.get(reference).is_none() {
                return Err(TypeInfoError::MissingReference { id, reference });
            }
        }
        Ok(())
    }
}

impl TypeInfoRead for TypeInfoStore {
    fn identity(&self) -> Arc<TypeInfoStoreIdentity> {
        self.identity()
    }
    fn metadata_owner(&self) -> Option<MetadataOwnerId> {
        self.metadata_owner()
    }
    fn get(&self, id: TypeInfoId) -> Option<&TypeInfo> {
        self.get(id)
    }
    fn iter(&self) -> Box<dyn Iterator<Item = &TypeInfo> + '_> {
        Box::new(self.iter())
    }
    fn semantic_receipt(
        &self,
        id: TypeInfoId,
        target: &TargetSpec,
    ) -> Option<&SemanticTypeReceipt> {
        self.semantic_receipt(id, target)
    }
    fn generation_inputs(&self, id: TypeInfoId) -> Option<&TypeInfoGenerationInputs> {
        self.generation_inputs(id)
    }
    fn find_source_type(&self, source_type: TypeId) -> Option<TypeInfoId> {
        self.find_source_type(source_type)
    }
    fn record_of(&self, source_type: TypeId, target: &TargetSpec) -> Option<TypeInfoId> {
        self.record_of(source_type, target)
    }
}

impl TypeInfoRead for TypeInfoGraph {
    fn identity(&self) -> Arc<TypeInfoStoreIdentity> {
        self.identity()
    }
    fn metadata_owner(&self) -> Option<MetadataOwnerId> {
        self.metadata_owner()
    }
    fn get(&self, id: TypeInfoId) -> Option<&TypeInfo> {
        self.get(id)
    }
    fn iter(&self) -> Box<dyn Iterator<Item = &TypeInfo> + '_> {
        Box::new(self.iter())
    }
    fn semantic_receipt(
        &self,
        id: TypeInfoId,
        target: &TargetSpec,
    ) -> Option<&SemanticTypeReceipt> {
        self.semantic_receipt(id, target)
    }
    fn generation_inputs(&self, id: TypeInfoId) -> Option<&TypeInfoGenerationInputs> {
        self.generation_inputs(id)
    }
    fn find_source_type(&self, source_type: TypeId) -> Option<TypeInfoId> {
        self.source_index().first.get(&source_type).copied()
    }
    fn record_of(&self, source_type: TypeId, target: &TargetSpec) -> Option<TypeInfoId> {
        let index = self.source_index();
        let first = *index.first.get(&source_type)?;
        if self.infos[&first].source.target == *target {
            Some(first)
        } else {
            index.other_targets.get(&(source_type, *target)).copied()
        }
    }
}

impl TypeInfoGraph {
    fn source_index(&self) -> &super::TypeInfoSourceIndex {
        self.source_index.get_or_init(|| {
            let mut index = super::TypeInfoSourceIndex::default();
            index.first.reserve(self.infos.len());
            // Preserve the live store's distinction even if a selection includes
            // only a declaration and omits the canonical signature descriptor.
            for (&id, info) in &self.infos {
                if !info.is_canonical {
                    continue;
                }
                let ty = info.source.ty.type_id();
                let first = *index.first.entry(ty).or_insert(id);
                if first != id && self.infos[&first].source.target != info.source.target {
                    index
                        .other_targets
                        .entry((ty, info.source.target))
                        .or_insert(id);
                }
            }
            Arc::new(index)
        })
    }
}

/// Scoped TypeInfo store access. Drop the guard before a callback or mutation.
pub enum TypeInfoStoreGuard<'a> {
    Borrowed(&'a dyn TypeInfoRead),
    Cell(Ref<'a, TypeInfoStore>),
}

impl<'a> Deref for TypeInfoStoreGuard<'a> {
    type Target = dyn TypeInfoRead + 'a;
    fn deref(&self) -> &Self::Target {
        match self {
            Self::Borrowed(store) => *store,
            Self::Cell(store) => &**store,
        }
    }
}

/// Lookup TypeInfo by canonical owner. A single store answers only for its own owner.
pub trait TypeInfoByOwner {
    fn type_info_store(&self, owner: MetadataOwnerId) -> Option<TypeInfoStoreGuard<'_>>;

    fn published_type_info_graph(&self, _id: TypeInfoId) -> Option<&super::PublishedTypeInfoGraph> {
        None
    }
}

impl TypeInfoByOwner for TypeInfoStore {
    fn type_info_store(&self, owner: MetadataOwnerId) -> Option<TypeInfoStoreGuard<'_>> {
        (self.metadata_owner() == Some(owner)).then_some(TypeInfoStoreGuard::Borrowed(self))
    }
}

impl TypeInfoByOwner for TypeInfoGraph {
    fn type_info_store(&self, owner: MetadataOwnerId) -> Option<TypeInfoStoreGuard<'_>> {
        (self.metadata_owner() == Some(owner)).then_some(TypeInfoStoreGuard::Borrowed(self))
    }
}

#[derive(Clone, Debug, Default)]
pub struct TypeInfoOwnerView<'a> {
    pub stores: BTreeMap<MetadataOwnerId, &'a dyn TypeInfoRead>,
}

impl<'a> TypeInfoOwnerView<'a> {
    pub fn new() -> Self {
        Self {
            stores: BTreeMap::new(),
        }
    }

    pub fn from_store(store: &'a dyn TypeInfoRead) -> Self {
        let mut view = Self::new();
        view.insert(store);
        view
    }

    pub fn insert(&mut self, store: &'a dyn TypeInfoRead) {
        if let Some(owner) = store.metadata_owner() {
            self.stores.insert(owner, store);
        }
    }
}

impl TypeInfoByOwner for TypeInfoOwnerView<'_> {
    fn type_info_store(&self, owner: MetadataOwnerId) -> Option<TypeInfoStoreGuard<'_>> {
        self.stores
            .get(&owner)
            .copied()
            .map(TypeInfoStoreGuard::Borrowed)
    }
}

/// Live-cell resolver. Borrows one store at a time; never holds all owner Refs.
#[derive(Clone, Copy)]
pub struct TypeInfoCellResolver<'a> {
    pub cells: &'a BTreeMap<MetadataOwnerId, &'a std::cell::RefCell<TypeInfoStore>>,
}

impl TypeInfoByOwner for TypeInfoCellResolver<'_> {
    fn type_info_store(&self, owner: MetadataOwnerId) -> Option<TypeInfoStoreGuard<'_>> {
        let cell = self.cells.get(&owner)?;
        let store = cell.borrow();
        (store.metadata_owner() == Some(owner)).then_some(TypeInfoStoreGuard::Cell(store))
    }
}
