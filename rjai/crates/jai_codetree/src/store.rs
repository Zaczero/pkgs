//! Versioned publication of Code trees: generation-checked node handles,
//! immutable snapshots with one editable view each, and journals that commit
//! a replacement revision and retire their base.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use jai_base::TypeInfoId;
use serde::{Deserialize, Serialize};

use crate::{
    CodeChildRole, CodeLiteralValue, CodeNode, CodeNodeFlags, CodeNodeId, CodeNodeKind,
    CodeProcedureFlags, CodeSource, CodeSyntaxContextId, CodeTree, CodeTreeError, CodeTreeOwnerId,
    CodeTreeVersion,
};

/// An immutable revision validated and issued by its Code tree store.
#[derive(Clone, Debug)]
pub struct PublishedCodeTree {
    tree: Arc<CodeTree>,
    allocator: Arc<CodeTreeVersionAllocator>,
}

impl PublishedCodeTree {
    pub fn owner(&self) -> CodeTreeOwnerId {
        self.allocator.owner()
    }

    pub fn version(&self) -> CodeTreeVersion {
        self.tree.version
    }

    pub fn tree(&self) -> &CodeTree {
        &self.tree
    }

    pub(crate) fn shared_tree(&self) -> Arc<CodeTree> {
        Arc::clone(&self.tree)
    }

    pub fn same_revision(&self, other: &Self) -> bool {
        self.owner() == other.owner()
            && self.version() == other.version()
            && Arc::ptr_eq(&self.tree, &other.tree)
    }
}

impl Deref for PublishedCodeTree {
    type Target = CodeTree;

    fn deref(&self) -> &Self::Target {
        self.tree()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct CodeHandle {
    pub version: CodeTreeVersion,
    pub root: CodeNodeId,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct CodeNodeHandle {
    pub version: CodeTreeVersion,
    pub node: CodeNodeId,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CodeNodeChildHandle {
    pub role: CodeChildRole,
    pub handle: CodeNodeHandle,
    pub modifier: crate::CodeArgumentModifier,
}

/// VM-safe projection of one public Code node. It contains only schema data and
/// generation-checked handles; no host references or arena addresses escape.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CodeNodeSnapshot {
    pub handle: CodeNodeHandle,
    pub kind: CodeNodeKind,
    pub flags: CodeNodeFlags,
    pub source: Option<CodeSource>,
    pub syntax_context: Option<CodeSyntaxContextId>,
    pub text: Option<String>,
    pub literal: Option<CodeLiteralValue>,
    pub child_edges: Vec<CodeNodeChildHandle>,
    pub enclosing_load: Option<crate::CodeNodeReference>,
    pub operator_type: Option<u32>,
    pub type_info_id: Option<TypeInfoId>,
    pub metadata: crate::CodeNodeData,
    pub procedure_call: Option<crate::CodeProcedureCallMetadata>,
    pub procedure_flags: CodeProcedureFlags,
    pub procedure_argument_count: u32,
}

/// A reservation cannot be forged or reused after publication fails.
#[derive(Debug)]
pub struct CodeTreeVersionReservation {
    allocator: Arc<CodeTreeVersionAllocator>,
    versions: Box<[CodeTreeVersion]>,
}

impl CodeTreeVersionReservation {
    pub fn owner(&self) -> CodeTreeOwnerId {
        self.allocator.owner()
    }

    pub fn versions(&self) -> &[CodeTreeVersion] {
        &self.versions
    }
}

/// Validated revisions awaiting visible publication in their issuing store.
#[derive(Debug)]
pub struct PreparedCodeTreeGroup {
    allocator: Arc<CodeTreeVersionAllocator>,
    pins: Vec<PublishedCodeTree>,
}

impl PreparedCodeTreeGroup {
    pub fn pin(&self, version: CodeTreeVersion) -> Option<PublishedCodeTree> {
        self.pins
            .iter()
            .find(|pin| pin.version() == version)
            .cloned()
    }
}

/// A validated, exclusive publication of prepared CodeTree groups.
///
/// The store remains mutably borrowed from validation through commit, so no
/// competing publication can invalidate the checked versions or references.
pub struct PreparedCodeTreeCommit<'store> {
    store: &'store mut CodeTreeStore,
    pins: Vec<PublishedCodeTree>,
}

impl PreparedCodeTreeCommit<'_> {
    /// Publish all authenticated pins in one store visibility update.
    pub fn commit(self) -> Vec<PublishedCodeTree> {
        let Self { store, pins } = self;
        {
            let trees = Arc::make_mut(&mut store.trees);
            for pin in &pins {
                trees.insert(pin.version(), pin.clone());
            }
        }
        Arc::make_mut(&mut store.publication_order)
            .extend(pins.iter().map(PublishedCodeTree::version));
        pins
    }
}

/// Published snapshots are immutable. Clones and empty same-owner stores share
/// the issuer's monotonic version sequence while keeping independent indexes.
#[derive(Debug)]
pub struct CodeTreeStore {
    trees: Arc<BTreeMap<CodeTreeVersion, PublishedCodeTree>>,
    publication_order: Arc<Vec<CodeTreeVersion>>,
    views: Arc<BTreeMap<CodeTreeVersion, CodeTree>>,
    next_version: Arc<CodeTreeVersionAllocator>,
    retired: Arc<BTreeSet<CodeTreeVersion>>,
    checkpoint_identity: Arc<()>,
}

#[derive(Debug)]
pub(crate) struct CodeTreeVersionAllocator {
    owner: CodeTreeOwnerId,
    next: AtomicU64,
}

impl CodeTreeVersionAllocator {
    fn fresh() -> Arc<Self> {
        Arc::new(Self {
            owner: CodeTreeOwnerId::fresh(),
            next: AtomicU64::new(1),
        })
    }

    pub(crate) fn owner(&self) -> CodeTreeOwnerId {
        self.owner
    }
}

impl Clone for CodeTreeStore {
    fn clone(&self) -> Self {
        Self {
            trees: Arc::clone(&self.trees),
            publication_order: Arc::clone(&self.publication_order),
            views: Arc::clone(&self.views),
            next_version: Arc::clone(&self.next_version),
            retired: Arc::clone(&self.retired),
            checkpoint_identity: Arc::new(()),
        }
    }
}

impl PartialEq for CodeTreeStore {
    fn eq(&self, other: &Self) -> bool {
        self.owner() == other.owner()
            && self.trees().eq(other.trees())
            && self.views == other.views
            && self.next_version() == other.next_version()
            && self.retired == other.retired
    }
}

impl Eq for CodeTreeStore {}

#[derive(Clone, Debug)]
pub struct CodeTreeStoreCheckpoint {
    publication_count: usize,
    store_identity: Arc<()>,
}

/// A detached CodeTree mutation transaction. The published base remains
/// immutable until `commit` validates and publishes the complete replacement.
#[derive(Clone, Debug)]
pub struct CodeTreeJournal {
    allocator: Arc<CodeTreeVersionAllocator>,
    base: CodeTreeVersion,
    tree: CodeTree,
    changed: BTreeSet<CodeNodeId>,
}

impl PartialEq for CodeTreeJournal {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.allocator, &other.allocator)
            && self.base == other.base
            && self.tree == other.tree
            && self.changed == other.changed
    }
}

impl Eq for CodeTreeJournal {}

impl CodeTreeJournal {
    pub fn owner(&self) -> CodeTreeOwnerId {
        self.allocator.owner()
    }

    pub fn authenticates_store(&self, store: &CodeTreeStore) -> bool {
        Arc::ptr_eq(&self.allocator, &store.next_version)
    }

    pub fn base_version(&self) -> CodeTreeVersion {
        self.base
    }

    pub fn changed_nodes(&self) -> &BTreeSet<CodeNodeId> {
        &self.changed
    }

    /// Return the detached tree snapshot used by consumers that need to
    /// project several fields from one journal state.
    pub fn tree(&self) -> &CodeTree {
        &self.tree
    }

    pub fn node(&self, handle: CodeNodeHandle) -> Result<&CodeNode, CodeTreeError> {
        self.ensure_handle(handle)?;
        self.tree.node(handle.node)
    }

    pub fn node_text(&self, handle: CodeNodeHandle) -> Result<String, CodeTreeError> {
        self.ensure_handle(handle)?;
        self.tree.node_text(handle.node)
    }

    pub fn children(&self, handle: CodeNodeHandle) -> Result<Vec<CodeNodeHandle>, CodeTreeError> {
        self.ensure_handle(handle)?;
        self.tree.child_handles(handle.node)
    }

    pub fn child_edges(
        &self,
        handle: CodeNodeHandle,
    ) -> Result<Vec<CodeNodeChildHandle>, CodeTreeError> {
        self.ensure_handle(handle)?;
        Ok(self
            .tree
            .node(handle.node)?
            .child_edges
            .iter()
            .map(|edge| CodeNodeChildHandle {
                modifier: edge.modifier,
                role: edge.role,
                handle: self.tree.handle(edge.node),
            })
            .collect())
    }

    pub fn render(&self, handle: CodeNodeHandle) -> Result<String, CodeTreeError> {
        self.ensure_handle(handle)?;
        self.tree.render_node(handle.node)
    }

    pub fn snapshot_from_node(&self, handle: CodeNodeHandle) -> Result<CodeTree, CodeTreeError> {
        self.ensure_handle(handle)?;
        self.tree.extract_subgraph(handle.node)
    }

    /// Replace a node with the supplied syntax and source relationship.
    /// Use `PublishedCodeTree::syntax_source` when copying an issued node.
    pub fn replace_node(
        &mut self,
        id: CodeNodeId,
        replacement: CodeNode,
    ) -> Result<(), CodeTreeError> {
        if self.tree.replace(id, replacement)? {
            self.changed.insert(id);
        }
        Ok(())
    }

    fn edit_node(
        &mut self,
        handle: CodeNodeHandle,
        edit: impl FnOnce(&mut CodeTree, CodeNodeId) -> Result<bool, CodeTreeError>,
    ) -> Result<(), CodeTreeError> {
        self.ensure_handle(handle)?;
        if edit(&mut self.tree, handle.node)? {
            self.changed.insert(handle.node);
        }
        Ok(())
    }

    pub fn set_text(
        &mut self,
        handle: CodeNodeHandle,
        text: Option<String>,
    ) -> Result<(), CodeTreeError> {
        self.edit_node(handle, |tree, node| tree.set_text(node, text))
    }

    pub fn set_operator_type(
        &mut self,
        handle: CodeNodeHandle,
        value: u32,
    ) -> Result<(), CodeTreeError> {
        self.edit_node(handle, |tree, node| tree.set_operator_type(node, value))
    }

    pub fn set_identifier_name(
        &mut self,
        handle: CodeNodeHandle,
        name: String,
    ) -> Result<(), CodeTreeError> {
        self.edit_node(handle, |tree, node| tree.set_identifier_name(node, name))
    }

    pub fn set_declaration_name(
        &mut self,
        handle: CodeNodeHandle,
        name: String,
    ) -> Result<(), CodeTreeError> {
        self.edit_node(handle, |tree, node| tree.set_declaration_name(node, name))
    }

    pub fn set_flags(
        &mut self,
        handle: CodeNodeHandle,
        flags: CodeNodeFlags,
    ) -> Result<(), CodeTreeError> {
        self.edit_node(handle, |tree, node| tree.set_flags(node, flags))
    }

    pub fn set_literal_s64(
        &mut self,
        handle: CodeNodeHandle,
        value: i64,
    ) -> Result<(), CodeTreeError> {
        self.edit_node(handle, |tree, node| tree.set_literal_s64(node, value))
    }

    pub fn set_literal_string(
        &mut self,
        handle: CodeNodeHandle,
        value: Vec<u8>,
    ) -> Result<(), CodeTreeError> {
        self.edit_node(handle, |tree, node| tree.set_literal_string(node, value))
    }

    pub fn set_child_edges(
        &mut self,
        handle: CodeNodeHandle,
        child_edges: &[CodeNodeChildHandle],
    ) -> Result<(), CodeTreeError> {
        self.ensure_handle(handle)?;
        let mut edges = Vec::with_capacity(child_edges.len());
        for edge in child_edges {
            self.ensure_handle(edge.handle)?;
            edges.push(crate::CodeNodeChild {
                modifier: edge.modifier,
                role: edge.role,
                node: edge.handle.node,
            });
        }
        if self.tree.set_child_edges(handle.node, edges)? {
            self.changed.insert(handle.node);
        }
        Ok(())
    }

    /// Accept a handle into this journal's base revision; the tree checks
    /// the node it names.
    fn ensure_handle(&self, handle: CodeNodeHandle) -> Result<(), CodeTreeError> {
        if handle.version != self.base {
            return Err(CodeTreeError::ForeignHandle {
                expected: self.base,
                actual: handle.version,
            });
        }
        Ok(())
    }

    pub fn commit(self, store: &mut CodeTreeStore) -> Result<CodeTreeVersion, CodeTreeError> {
        if !self.authenticates_store(store) {
            return Err(CodeTreeError::JournalIssuerMismatch {
                expected: self.owner(),
                actual: store.owner(),
            });
        }
        if store.live(self.base).is_none() {
            return Err(CodeTreeError::StaleHandle(self.base));
        }
        let tree = if self.tree.validate().is_ok() {
            self.tree
        } else {
            self.tree.extract_subgraph(self.tree.root)?
        };
        let version = store.publish(tree)?.version();
        store.retire(self.base);
        Ok(version)
    }
}

impl CodeTreeStore {
    /// Create a store with a fresh, non-reusable publication identity.
    ///
    /// The numeric identity is descriptive; it cannot be used to mint another
    /// store in the same version space.
    ///
    /// ```compile_fail
    /// use jai_codetree::{CodeTreeOwnerId, CodeTreeStore};
    ///
    /// let _ = CodeTreeStore::new_for_owner(CodeTreeOwnerId(1));
    /// ```
    pub fn new() -> Self {
        Self::with_allocator(CodeTreeVersionAllocator::fresh())
    }

    /// Create an empty store with independent indexes in this issuer's version space.
    pub fn empty_same_owner(&self) -> Self {
        Self::with_allocator(Arc::clone(&self.next_version))
    }

    fn with_allocator(next_version: Arc<CodeTreeVersionAllocator>) -> Self {
        Self {
            trees: Arc::new(BTreeMap::new()),
            publication_order: Arc::new(Vec::new()),
            views: Arc::new(BTreeMap::new()),
            next_version,
            retired: Arc::new(BTreeSet::new()),
            checkpoint_identity: Arc::new(()),
        }
    }

    pub fn owner(&self) -> CodeTreeOwnerId {
        self.next_version.owner()
    }

    /// Iterate all published revisions in publication order, including retired
    /// revisions that remain available through their immutable pins.
    pub fn trees(&self) -> impl ExactSizeIterator<Item = &CodeTree> + DoubleEndedIterator {
        self.publication_order.iter().map(|version| {
            self.trees
                .get(version)
                .expect("publication order names a stored tree")
                .tree()
        })
    }

    pub fn len(&self) -> usize {
        self.trees.len()
    }

    pub fn is_empty(&self) -> bool {
        self.trees.is_empty()
    }

    /// The first version not yet reserved for this owner. This observation does
    /// not reserve it; use `reserve_versions` to claim versions for publication.
    pub fn next_version(&self) -> u64 {
        self.next_version.next.load(Ordering::Relaxed)
    }

    pub fn retired_versions(&self) -> &BTreeSet<CodeTreeVersion> {
        &self.retired
    }

    /// Capture the append-only publication state. A remap transaction only
    /// publishes detached trees; journal commits that retire existing versions
    /// are a separate mutation boundary.
    pub fn checkpoint(&self) -> CodeTreeStoreCheckpoint {
        CodeTreeStoreCheckpoint {
            publication_count: self.publication_order.len(),
            store_identity: Arc::clone(&self.checkpoint_identity),
        }
    }

    pub fn rollback(&mut self, checkpoint: &CodeTreeStoreCheckpoint) {
        assert!(Arc::ptr_eq(
            &self.checkpoint_identity,
            &checkpoint.store_identity
        ));
        assert!(checkpoint.publication_count <= self.publication_order.len());
        let removed = self.publication_order[checkpoint.publication_count..]
            .iter()
            .copied()
            .collect::<BTreeSet<_>>();
        Arc::make_mut(&mut self.trees).retain(|version, _| !removed.contains(version));
        Arc::make_mut(&mut self.publication_order).truncate(checkpoint.publication_count);
        let live: BTreeSet<_> = self
            .publication_order
            .iter()
            .copied()
            .filter(|version| !self.retired.contains(version))
            .collect();
        Arc::make_mut(&mut self.views).retain(|version, _| live.contains(version));
    }

    /// Reserve revisions before stamping drafts that refer to one another.
    /// The version sequence advances even if later publication fails.
    pub fn reserve_versions(
        &self,
        count: usize,
    ) -> Result<CodeTreeVersionReservation, CodeTreeError> {
        let count = u64::try_from(count).map_err(|_| CodeTreeError::VersionSpaceExhausted)?;
        let start = self
            .next_version
            .next
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |next| {
                next.checked_add(count)
            })
            .map_err(|_| CodeTreeError::VersionSpaceExhausted)?;
        let versions = (start..start + count)
            .map(CodeTreeVersion)
            .collect::<Vec<_>>()
            .into_boxed_slice();
        Ok(CodeTreeVersionReservation {
            allocator: Arc::clone(&self.next_version),
            versions,
        })
    }

    /// Validate and publish all mutually referring drafts as one group.
    pub fn publish_group(
        &mut self,
        reservation: CodeTreeVersionReservation,
        drafts: Vec<CodeTree>,
    ) -> Result<Vec<PublishedCodeTree>, CodeTreeError> {
        let prepared = self.prepare_group(reservation, drafts)?;
        self.commit_group(prepared)
    }

    /// Authenticate and pin a group without exposing it to live lookup or editing.
    pub fn prepare_group(
        &self,
        reservation: CodeTreeVersionReservation,
        drafts: Vec<CodeTree>,
    ) -> Result<PreparedCodeTreeGroup, CodeTreeError> {
        self.prepare_group_with_prepared_references(reservation, drafts, &[])
    }

    /// Prepare new trees that may refer to other still-private groups from
    /// this store. None of the referenced or new pins become discoverable.
    pub fn prepare_group_with_prepared_references(
        &self,
        reservation: CodeTreeVersionReservation,
        drafts: Vec<CodeTree>,
        prepared_references: &[&PreparedCodeTreeGroup],
    ) -> Result<PreparedCodeTreeGroup, CodeTreeError> {
        if !Arc::ptr_eq(&reservation.allocator, &self.next_version) {
            return Err(CodeTreeError::ReservationAllocatorMismatch {
                owner: self.owner(),
            });
        }
        if reservation.versions.len() != drafts.len() {
            return Err(CodeTreeError::ReservationCountMismatch {
                reserved: reservation.versions.len(),
                drafts: drafts.len(),
            });
        }
        let drafts = drafts
            .into_iter()
            .zip(reservation.versions.iter().copied())
            .map(|(tree, expected)| {
                if tree.version != expected {
                    return Err(CodeTreeError::ReservationVersionMismatch {
                        expected,
                        actual: tree.version,
                    });
                }
                tree.validate()?;
                Ok((expected, tree))
            })
            .collect::<Result<Vec<_>, CodeTreeError>>()?;
        let drafts_by_version = drafts
            .iter()
            .map(|(version, tree)| (*version, tree))
            .collect::<BTreeMap<_, _>>();
        let mut referenced_by_version = BTreeMap::new();
        for group in prepared_references {
            if !Arc::ptr_eq(&group.allocator, &self.next_version) {
                return Err(CodeTreeError::ReservationAllocatorMismatch {
                    owner: self.owner(),
                });
            }
            for pin in &group.pins {
                if self.trees.contains_key(&pin.version())
                    || referenced_by_version
                        .insert(pin.version(), pin.tree())
                        .is_some()
                {
                    return Err(CodeTreeError::DuplicateVersion(pin.version()));
                }
            }
        }
        self.validate_group_references_with_prepared(&drafts_by_version, &referenced_by_version)?;
        Ok(PreparedCodeTreeGroup {
            allocator: Arc::clone(&self.next_version),
            pins: drafts
                .into_iter()
                .map(|(_, tree)| PublishedCodeTree {
                    tree: Arc::new(tree),
                    allocator: Arc::clone(&self.next_version),
                })
                .collect(),
        })
    }

    fn validate_group_references(
        &self,
        drafts_by_version: &BTreeMap<CodeTreeVersion, &CodeTree>,
    ) -> Result<(), CodeTreeError> {
        self.validate_group_references_with_prepared(drafts_by_version, &BTreeMap::new())
    }

    fn validate_group_references_with_prepared(
        &self,
        drafts_by_version: &BTreeMap<CodeTreeVersion, &CodeTree>,
        prepared_by_version: &BTreeMap<CodeTreeVersion, &CodeTree>,
    ) -> Result<(), CodeTreeError> {
        for (version, tree) in drafts_by_version {
            if self.trees.contains_key(version) {
                return Err(CodeTreeError::DuplicateVersion(*version));
            }
            tree.try_for_each_graph_reference(|reference| {
                match reference {
                    crate::CodeNodeReference::Local(node) => {
                        tree.node(node)?;
                    },
                    crate::CodeNodeReference::Owned { owner, handle } if owner == self.owner() => {
                        let target = drafts_by_version
                            .get(&handle.version)
                            .copied()
                            .or_else(|| prepared_by_version.get(&handle.version).copied())
                            .or_else(|| {
                                self.trees.get(&handle.version).map(PublishedCodeTree::tree)
                            })
                            .ok_or(CodeTreeError::StaleHandle(handle.version))?;
                        target.node(handle.node)?;
                    },
                    crate::CodeNodeReference::Owned { .. } => {},
                }
                Ok(())
            })?;
        }

        Ok(())
    }

    /// Publish exactly the authenticated pins retained by preparation.
    pub fn commit_group(
        &mut self,
        prepared: PreparedCodeTreeGroup,
    ) -> Result<Vec<PublishedCodeTree>, CodeTreeError> {
        Ok(self.prepare_commit_groups(&[&prepared])?.commit())
    }

    /// Validate prepared groups together without consuming or changing them
    /// on refusal. The returned token retains the exclusive store borrow until
    /// their pins are published or the token is dropped.
    pub fn prepare_commit_groups<'store>(
        &'store mut self,
        prepared: &[&PreparedCodeTreeGroup],
    ) -> Result<PreparedCodeTreeCommit<'store>, CodeTreeError> {
        let mut pins_by_version = BTreeMap::new();
        for group in prepared {
            if !Arc::ptr_eq(&group.allocator, &self.next_version) {
                return Err(CodeTreeError::ReservationAllocatorMismatch {
                    owner: self.owner(),
                });
            }
            for pin in &group.pins {
                if self.trees.contains_key(&pin.version())
                    || pins_by_version.insert(pin.version(), pin).is_some()
                {
                    return Err(CodeTreeError::DuplicateVersion(pin.version()));
                }
            }
        }
        let drafts_by_version = pins_by_version
            .iter()
            .map(|(version, pin)| (*version, pin.tree()))
            .collect::<BTreeMap<_, _>>();
        self.validate_group_references(&drafts_by_version)?;
        let pins = pins_by_version.into_values().cloned().collect::<Vec<_>>();
        Ok(PreparedCodeTreeCommit { store: self, pins })
    }

    pub fn publish(&mut self, mut tree: CodeTree) -> Result<PublishedCodeTree, CodeTreeError> {
        let reservation = self.reserve_versions(1)?;
        tree.version = reservation.versions[0];
        self.publish_group(reservation, vec![tree])?
            .pop()
            .ok_or(CodeTreeError::Empty)
    }

    fn retire(&mut self, version: CodeTreeVersion) {
        Arc::make_mut(&mut self.retired).insert(version);
        Arc::make_mut(&mut self.views).remove(&version);
    }

    /// Published immutable snapshot. The returned pin remains valid even if a
    /// newer revision retires this version from live-view lookup.
    pub fn published(&self, version: CodeTreeVersion) -> Option<PublishedCodeTree> {
        self.trees.get(&version).cloned()
    }

    pub fn pins(&self) -> impl Iterator<Item = &PublishedCodeTree> {
        self.trees.values()
    }

    fn published_tree(&self, version: CodeTreeVersion) -> Result<&CodeTree, CodeTreeError> {
        self.trees
            .get(&version)
            .map(PublishedCodeTree::tree)
            .ok_or(CodeTreeError::StaleHandle(version))
    }

    /// The published tree a `Code` handle names.
    pub fn code(&self, handle: CodeHandle) -> Result<&CodeTree, CodeTreeError> {
        let tree = self.published_tree(handle.version)?;
        tree.check_root(handle.root)?;
        Ok(tree)
    }

    pub fn code_handle(&self, version: CodeTreeVersion) -> Result<CodeHandle, CodeTreeError> {
        let tree = self.published_tree(version)?;
        Ok(CodeHandle {
            version,
            root: tree.root,
        })
    }

    pub fn begin_journal(
        &self,
        version: CodeTreeVersion,
    ) -> Result<CodeTreeJournal, CodeTreeError> {
        let tree = self
            .live(version)
            .ok_or(CodeTreeError::StaleHandle(version))?;
        let tree = if self.views.contains_key(&version) {
            tree.clone()
        } else {
            self.trees
                .get(&version)
                .ok_or(CodeTreeError::StaleHandle(version))?
                .copy_with_sources()?
        };
        Ok(CodeTreeJournal {
            allocator: Arc::clone(&self.next_version),
            base: version,
            tree,
            changed: BTreeSet::new(),
        })
    }

    /// Editable view if one exists, otherwise the published snapshot.
    /// Retired versions are absent even if a view was left behind.
    pub fn live(&self, version: CodeTreeVersion) -> Option<&CodeTree> {
        if self.retired.contains(&version) {
            return None;
        }
        self.views
            .get(&version)
            .or_else(|| self.trees.get(&version).map(PublishedCodeTree::tree))
    }

    /// Create the one editable view for `version` from the published snapshot
    /// if it does not already exist. Later callers alias this graph.
    pub fn ensure_view(
        &mut self,
        version: CodeTreeVersion,
    ) -> Result<&mut CodeTree, CodeTreeError> {
        if self.retired.contains(&version) {
            return Err(CodeTreeError::StaleHandle(version));
        }
        if !self.views.contains_key(&version) {
            let tree = self
                .trees
                .get(&version)
                .ok_or(CodeTreeError::StaleHandle(version))?
                .copy_with_sources()?;
            Arc::make_mut(&mut self.views).insert(version, tree);
        }
        Ok(Arc::make_mut(&mut self.views)
            .get_mut(&version)
            .expect("view inserted"))
    }

    pub fn set_literal_s64(
        &mut self,
        handle: CodeNodeHandle,
        value: i64,
    ) -> Result<(), CodeTreeError> {
        self.ensure_view(handle.version)?
            .set_literal_s64(handle.node, value)
            .map(drop)
    }

    pub fn set_operator_type(
        &mut self,
        handle: CodeNodeHandle,
        value: u32,
    ) -> Result<(), CodeTreeError> {
        self.ensure_view(handle.version)?
            .set_operator_type(handle.node, value)
            .map(drop)
    }

    pub fn set_literal_string(
        &mut self,
        handle: CodeNodeHandle,
        value: Vec<u8>,
    ) -> Result<(), CodeTreeError> {
        self.ensure_view(handle.version)?
            .set_literal_string(handle.node, value)
            .map(drop)
    }

    pub fn set_flags(
        &mut self,
        handle: CodeNodeHandle,
        flags: CodeNodeFlags,
    ) -> Result<(), CodeTreeError> {
        self.ensure_view(handle.version)?
            .set_flags(handle.node, flags)
            .map(drop)
    }

    pub fn set_identifier_name(
        &mut self,
        handle: CodeNodeHandle,
        name: String,
    ) -> Result<(), CodeTreeError> {
        self.ensure_view(handle.version)?
            .set_identifier_name(handle.node, name)
            .map(drop)
    }

    pub fn set_declaration_name(
        &mut self,
        handle: CodeNodeHandle,
        name: String,
    ) -> Result<(), CodeTreeError> {
        self.ensure_view(handle.version)?
            .set_declaration_name(handle.node, name)
            .map(drop)
    }

    /// Copy a live subtree while retaining each issued source occurrence.
    /// The returned tree keeps those source pins after the store retires them.
    ///
    /// # Errors
    /// Returns an error for a stale version, invalid node, or invalid subtree.
    pub fn extract_live_node(&self, handle: CodeNodeHandle) -> Result<CodeTree, CodeTreeError> {
        let source = self
            .live(handle.version)
            .ok_or(CodeTreeError::StaleHandle(handle.version))?;
        let published = if self.views.contains_key(&handle.version) {
            None
        } else {
            Some(
                self.trees
                    .get(&handle.version)
                    .ok_or(CodeTreeError::StaleHandle(handle.version))?,
            )
        };
        source.extract_subgraph_with_source(handle.node, published)
    }

    /// Publish a new immutable revision from the current live graph at `handle`.
    /// The source snapshot and its editable view are left unchanged.
    pub fn snapshot_from_node(
        &mut self,
        handle: CodeNodeHandle,
    ) -> Result<CodeTreeVersion, CodeTreeError> {
        let extracted = self.extract_live_node(handle)?;
        Ok(self.publish(extracted)?.version())
    }

    pub fn node(&self, handle: CodeNodeHandle) -> Result<&CodeNode, CodeTreeError> {
        self.published_tree(handle.version)?.node(handle.node)
    }

    pub fn snapshot(&self, handle: CodeNodeHandle) -> Result<CodeNodeSnapshot, CodeTreeError> {
        self.published_tree(handle.version)?.snapshot(handle.node)
    }

    pub fn node_text(&self, handle: CodeNodeHandle) -> Result<String, CodeTreeError> {
        self.published_tree(handle.version)?.node_text(handle.node)
    }

    pub fn cast_node(
        &self,
        handle: CodeNodeHandle,
        expected: CodeNodeKind,
    ) -> Result<CodeNodeHandle, CodeTreeError> {
        self.published_tree(handle.version)?
            .node_of_kind(handle.node, expected)?;
        Ok(handle)
    }

    pub fn children(&self, handle: CodeNodeHandle) -> Result<Vec<CodeNodeHandle>, CodeTreeError> {
        self.published_tree(handle.version)?
            .child_handles(handle.node)
    }

    /// Return the tree in deterministic schema order (preorder). Every handle
    /// retains the source version, making traversal safe across immutable edits.
    pub fn preorder(&self, handle: CodeHandle) -> Result<Vec<CodeNodeHandle>, CodeTreeError> {
        self.code(handle)?.preorder()
    }

    pub fn postorder(&self, handle: CodeHandle) -> Result<Vec<CodeNodeHandle>, CodeTreeError> {
        self.code(handle)?.postorder()
    }

    pub fn render(&self, handle: CodeNodeHandle) -> Result<String, CodeTreeError> {
        self.published_tree(handle.version)?
            .render_node(handle.node)
    }

    /// Publish a replacement revision using the replacement's source relationship.
    /// Copying an issued node requires its retained `syntax_source`.
    pub fn edit(
        &mut self,
        version: CodeTreeVersion,
        id: CodeNodeId,
        replacement: CodeNode,
    ) -> Result<CodeTreeVersion, CodeTreeError> {
        let mut journal = self.begin_journal(version)?;
        journal.replace_node(id, replacement)?;
        journal.commit(self)
    }
}

impl Default for CodeTreeStore {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests;
