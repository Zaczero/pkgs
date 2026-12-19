use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;

use super::{
    CodeTreeRuntime, CodeTreeRuntimeError, CodeValue, authenticated_code_store, map_code_tree_error,
};
use crate::OwnedCode;

/// The code trees one compile-time job sees and the store that receives new code.
#[derive(Clone)]
pub struct CodeCells {
    /// Store that receives newly captured Code and supplies its owner identity.
    pub destination: Option<Rc<RefCell<jai_codetree::CodeTreeStore>>>,
    /// Candidate source stores, keyed by their claimed owner and checked on lookup.
    pub stores:
        Rc<BTreeMap<jai_semantic_model::MetadataOwnerId, Rc<RefCell<jai_codetree::CodeTreeStore>>>>,
}

/// An exact immutable observation of a Code value and its authenticated graph closure.
#[derive(Clone, Debug)]
pub struct PinnedCodeValue {
    value: CodeValue,
    graph: std::sync::Arc<jai_codetree::CodeGraphImage>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CodeValueCaptureError {
    Runtime(CodeTreeRuntimeError),
    Graph(jai_codetree::CodeGraphImageError),
    MissingPublicationOwner,
    PublicationOwnerBusy,
}

impl PinnedCodeValue {
    pub(crate) fn from_graph(
        value: CodeValue,
        graph: jai_codetree::CodeGraphImage,
    ) -> Result<Self, CodeValueCaptureError> {
        Self::from_shared_graph(value, std::sync::Arc::new(graph))
    }

    pub(crate) fn from_shared_graph(
        value: CodeValue,
        graph: std::sync::Arc<jai_codetree::CodeGraphImage>,
    ) -> Result<Self, CodeValueCaptureError> {
        let handle = value.node();
        let primary = graph.tree(value.owner().into(), handle.version).ok_or(
            CodeValueCaptureError::Runtime(CodeTreeRuntimeError::StaleHandle(handle.version)),
        )?;
        if matches!(value, CodeValue::Code(_)) && handle.node != primary.tree().root {
            return Err(CodeValueCaptureError::Runtime(
                CodeTreeRuntimeError::InvalidValue,
            ));
        }
        primary
            .tree()
            .node(handle.node)
            .map_err(map_code_tree_error)
            .map_err(CodeValueCaptureError::Runtime)?;
        Ok(Self { value, graph })
    }

    pub fn value(&self) -> CodeValue {
        self.value
    }

    pub fn graph(&self) -> &jai_codetree::CodeGraphImage {
        &self.graph
    }

    /// Select another node from the already authenticated closure. This
    /// preserves its exact pins without closing or scanning the graph again.
    pub fn for_node(&self, node: crate::OwnedCodeNode) -> Result<Self, CodeValueCaptureError> {
        self.graph
            .tree(node.owner.into(), node.handle.version)
            .ok_or(CodeValueCaptureError::Runtime(
                CodeTreeRuntimeError::StaleHandle(node.handle.version),
            ))?
            .tree()
            .node(node.handle.node)
            .map_err(map_code_tree_error)
            .map_err(CodeValueCaptureError::Runtime)?;
        Ok(Self {
            value: CodeValue::Node(node),
            graph: std::sync::Arc::clone(&self.graph),
        })
    }

    pub fn value_key(&self) -> jai_semantic_model::CodeReferenceKey {
        jai_semantic_model::CodeReferenceKey {
            graph: self
                .graph
                .revision_identity_for(self.value.owner().into(), self.value.node().version)
                .expect("a pinned value retains its selected revision"),
            node: self.value.node().node,
            kind: match self.value {
                CodeValue::Code(_) => jai_semantic_model::CodeReferenceKind::Code,
                CodeValue::Node(_) => jai_semantic_model::CodeReferenceKind::Node,
            },
        }
    }
}

impl std::fmt::Debug for CodeCells {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CodeCells")
            .field("has_destination", &self.destination.is_some())
            .field("source_owners", &self.stores.keys())
            .finish()
    }
}

impl CodeCells {
    /// Publish a fully captured syntax graph in this job's destination store.
    /// Capture and validation finish before mutation; retained node origins own
    /// their immutable source backing independently of the old live stores.
    pub fn publish_syntax(
        &self,
        tree: jai_codetree::CodeTree,
    ) -> Result<PinnedCodeValue, CodeValueCaptureError> {
        let mut destination = self
            .destination
            .as_ref()
            .ok_or(CodeValueCaptureError::MissingPublicationOwner)?
            .try_borrow_mut()
            .map_err(|_| CodeValueCaptureError::PublicationOwnerBusy)?;
        let destination_owner = destination.owner();
        // A store's version allocator is shared and monotonic: rollback can
        // hide a publication, but cannot undo its reservation. Pin providers
        // (including transitive providers) before reserving the new revision.
        let mut providers = BTreeMap::new();
        let mut pending = Vec::new();
        let collect = |t: &jai_codetree::CodeTree, pending: &mut Vec<_>| {
            pending.extend(
                t.nodes
                    .iter()
                    .flat_map(|node| node.references())
                    .filter_map(|edge| match edge {
                        jai_codetree::CodeNodeReference::Local(_) => None,
                        jai_codetree::CodeNodeReference::Owned { owner, handle } => {
                            Some((owner, handle))
                        },
                    }),
            );
        };
        collect(&tree, &mut pending);
        while let Some((owner, handle)) = pending.pop() {
            if owner == destination_owner && handle.version.0 == destination.next_version() {
                // A reference within the new revision is validated by prepare_group.
                continue;
            }
            let key = (owner, handle.version);
            let pin = match providers.entry(key) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    let pin = if owner == destination_owner {
                        destination.published(handle.version)
                    } else {
                        let store = self
                            .stores
                            .get(&owner.into())
                            .ok_or(CodeValueCaptureError::Runtime(
                                CodeTreeRuntimeError::InvalidValue,
                            ))?
                            .try_borrow()
                            .map_err(|_| {
                                CodeValueCaptureError::Runtime(
                                    CodeTreeRuntimeError::BorrowUnavailable {
                                        owner: owner.into(),
                                    },
                                )
                            })?;
                        authenticated_code_store(&store, owner.into())
                            .map_err(CodeValueCaptureError::Runtime)?;
                        store.published(handle.version)
                    }
                    .ok_or(CodeValueCaptureError::Runtime(
                        CodeTreeRuntimeError::StaleHandle(handle.version),
                    ))?;
                    collect(pin.tree(), &mut pending);
                    entry.insert(pin)
                },
            };
            if pin.tree().node(handle.node).is_err() {
                return Err(CodeValueCaptureError::Graph(
                    jai_codetree::CodeGraphImageError::InvalidReference {
                        owner,
                        version: handle.version,
                        node: handle.node,
                    },
                ));
            }
        }
        let invalid = |error| CodeValueCaptureError::Runtime(map_code_tree_error(error));
        let reservation = destination.reserve_versions(1).map_err(invalid)?;
        let version = reservation.versions()[0];
        let mut tree = tree;
        tree.version = version;
        let group = destination
            .prepare_group(reservation, vec![tree])
            .map_err(invalid)?;
        let pin = group.pin(version).expect("prepared single draft");
        let value = CodeValue::Code(OwnedCode {
            owner: destination_owner.into(),
            handle: jai_codetree::CodeHandle {
                version,
                root: pin.tree().root,
            },
        });
        let graph = jai_codetree::CodeGraphImage::close(pin, |owner, version| {
            providers.get(&(owner, version)).cloned()
        })
        .map_err(CodeValueCaptureError::Graph)?;
        let result = PinnedCodeValue::from_graph(value, graph)?;
        destination.commit_group(group).map_err(invalid)?;
        Ok(result)
    }

    pub fn with_sources(&self, sources: &Self) -> Result<Self, CodeTreeRuntimeError> {
        let mut stores = (*self.stores).clone();
        let source_destination = sources.destination.as_ref().map(|cell| {
            (
                jai_semantic_model::MetadataOwnerId::from(cell.borrow().owner()),
                cell,
            )
        });
        for (owner, cell) in sources
            .stores
            .iter()
            .map(|(owner, cell)| (*owner, cell))
            .chain(source_destination)
        {
            if let Some(destination) = &self.destination
                && jai_semantic_model::MetadataOwnerId::from(destination.borrow().owner()) == owner
                && !Rc::ptr_eq(destination, cell)
            {
                return Err(CodeTreeRuntimeError::InvalidValue);
            }
            match stores.entry(owner) {
                std::collections::btree_map::Entry::Vacant(entry) => {
                    entry.insert(Rc::clone(cell));
                },
                std::collections::btree_map::Entry::Occupied(entry)
                    if Rc::ptr_eq(entry.get(), cell) => {},
                std::collections::btree_map::Entry::Occupied(_) => {
                    return Err(CodeTreeRuntimeError::InvalidValue);
                },
            }
        }
        Ok(Self {
            destination: self.destination.clone(),
            stores: Rc::new(stores),
        })
    }

    fn destination_cell(
        &self,
    ) -> Result<&RefCell<jai_codetree::CodeTreeStore>, CodeTreeRuntimeError> {
        self.destination
            .as_deref()
            .ok_or(CodeTreeRuntimeError::InvalidValue)
    }

    fn destination_owner(
        &self,
    ) -> Result<jai_semantic_model::MetadataOwnerId, CodeTreeRuntimeError> {
        Ok(self.destination_cell()?.borrow().owner().into())
    }

    fn store_cell(
        &self,
        owner: jai_semantic_model::MetadataOwnerId,
    ) -> Result<&RefCell<jai_codetree::CodeTreeStore>, CodeTreeRuntimeError> {
        if let Some(destination) = self.destination.as_deref() {
            let destination_owner = destination
                .try_borrow()
                .map_err(|_| CodeTreeRuntimeError::BorrowUnavailable { owner })?
                .owner()
                .into();
            if owner == destination_owner {
                return Ok(destination);
            }
        }

        let store = self
            .stores
            .get(&owner)
            .map(Rc::as_ref)
            .ok_or(CodeTreeRuntimeError::InvalidValue)?;
        let guard = store
            .try_borrow()
            .map_err(|_| CodeTreeRuntimeError::BorrowUnavailable { owner })?;
        authenticated_code_store(&guard, owner)?;
        Ok(store)
    }

    /// Pin each published revision once. Later edits or publication do not change the
    /// captured graph, and refusal performs no mutation of the original cells.
    pub fn pin(&self, value: CodeValue) -> Result<PinnedCodeValue, CodeValueCaptureError> {
        let resolve = |owner, version| {
            let cell = self.store_cell(owner)?;
            let store = cell
                .try_borrow()
                .map_err(|_| CodeTreeRuntimeError::BorrowUnavailable { owner })?;
            store
                .published(version)
                .ok_or(CodeTreeRuntimeError::StaleHandle(version))
        };
        let handle = value.node();
        let primary =
            resolve(value.owner(), handle.version).map_err(CodeValueCaptureError::Runtime)?;
        let mut unavailable = None;
        let graph = jai_codetree::CodeGraphImage::close(primary, |owner, version| {
            match resolve(owner.into(), version) {
                Ok(pin) => Some(pin),
                Err(error) => {
                    unavailable = Some(error);
                    None
                },
            }
        });
        if let Some(error) = unavailable {
            return Err(CodeValueCaptureError::Runtime(error));
        }
        PinnedCodeValue::from_graph(value, graph.map_err(CodeValueCaptureError::Graph)?)
    }

    /// Run `query` with the value's source and every provider borrowed for reading.
    pub fn query<T>(
        &self,
        value: CodeValue,
        query: impl FnOnce(CodeTreeRuntime<'_>) -> Result<T, CodeTreeRuntimeError>,
    ) -> Result<T, CodeTreeRuntimeError> {
        let source_owner = value.owner();
        let source_cell = self.store_cell(source_owner)?;
        let source = source_cell.borrow();

        let destination = self.destination.as_deref();
        let destination_owner = destination.map(|cell| cell.borrow().owner().into());
        let provider_cells = self
            .stores
            .iter()
            .filter(|(owner, _)| **owner != source_owner && Some(**owner) != destination_owner)
            .collect::<Vec<_>>();
        let guards = provider_cells
            .iter()
            .map(|(_, cell)| cell.borrow())
            .collect::<Vec<_>>();
        let mut owners = provider_cells
            .iter()
            .map(|(owner, _)| **owner)
            .zip(guards.iter().map(|guard| &**guard))
            .collect::<BTreeMap<_, _>>();
        let destination_guard = destination
            .filter(|_| destination_owner.is_some_and(|owner| owner != source_owner))
            .map(|cell| cell.borrow());
        if let (Some(owner), Some(guard)) = (destination_owner, destination_guard.as_ref()) {
            owners.insert(owner, &**guard);
        }
        owners.insert(source_owner, &*source);
        query(CodeTreeRuntime::new(&source).with_owners(&owners))
    }

    /// Apply `edit` to the live tree holding `value`.
    pub fn edit(
        &self,
        value: CodeValue,
        edit: impl FnOnce(
            &mut jai_codetree::CodeTreeStore,
            jai_codetree::CodeNodeHandle,
        ) -> Result<(), jai_codetree::CodeTreeError>,
    ) -> Result<(), CodeTreeRuntimeError> {
        let mut store = self.store_cell(value.owner())?.borrow_mut();
        edit(&mut store, value.node()).map_err(map_code_tree_error)
    }

    /// `compiler_get_code`: the subtree at `value` as a new `Code` in the
    /// destination store.
    pub fn get_code(&self, value: CodeValue) -> Result<CodeValue, CodeTreeRuntimeError> {
        let handle = value.node();
        let extracted = {
            let store = self.store_cell(value.owner())?.borrow();
            store
                .extract_live_node(handle)
                .map_err(map_code_tree_error)?
        };
        let destination_owner = self.destination_owner()?;
        let mut destination = self.store_cell(destination_owner)?.borrow_mut();
        let pin = destination
            .publish(extracted)
            .map_err(map_code_tree_error)?;
        let handle = destination
            .code_handle(pin.version())
            .map_err(map_code_tree_error)?;
        Ok(CodeValue::Code(OwnedCode {
            owner: destination_owner,
            handle,
        }))
    }
}
