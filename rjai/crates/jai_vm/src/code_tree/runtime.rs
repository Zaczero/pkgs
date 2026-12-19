//! Code projections over an internal edit session or an exact immutable graph.

use std::collections::BTreeMap;

use super::{
    CodeSourceSpan, CodeTreeRuntimeError, CodeValue, authenticated_code_store, map_code_tree_error,
};
use crate::{OwnedCode, OwnedCodeNode};

/// The VM-facing CodeTree reader. Values are generation-qualified; a pinned
/// source reads exact published revisions without retaining live store access.
pub struct CodeTreeRuntime<'a> {
    source: CodeReadSource<'a>,
}

/// The authority supplying a Code read: either a local edit session or exact
/// immutable published revisions retained independently of their stores.
enum CodeReadSource<'a> {
    Store {
        store: &'a jai_codetree::CodeTreeStore,
        journal: Option<&'a jai_codetree::CodeTreeJournal>,
        owners: Option<
            &'a BTreeMap<jai_semantic_model::MetadataOwnerId, &'a jai_codetree::CodeTreeStore>,
        >,
    },
    Graph(&'a jai_codetree::CodeGraphImage),
}

fn owned_code(
    owner: jai_semantic_model::MetadataOwnerId,
    handle: jai_codetree::CodeHandle,
) -> CodeValue {
    CodeValue::Code(OwnedCode { owner, handle })
}

fn owned_node(
    owner: jai_semantic_model::MetadataOwnerId,
    handle: jai_codetree::CodeNodeHandle,
) -> CodeValue {
    CodeValue::Node(OwnedCodeNode { owner, handle })
}

impl<'a> CodeTreeRuntime<'a> {
    pub fn new(store: &'a jai_codetree::CodeTreeStore) -> Self {
        Self {
            source: CodeReadSource::Store {
                store,
                journal: None,
                owners: None,
            },
        }
    }

    /// Read the exact pinned revisions, without consulting live store edits.
    pub fn from_graph(graph: &'a jai_codetree::CodeGraphImage) -> Self {
        Self {
            source: CodeReadSource::Graph(graph),
        }
    }

    /// Supply local store owners. An immutable graph already retains its
    /// complete owner closure and cannot be overridden by mutable stores.
    pub fn with_owners(
        mut self,
        owners: &'a BTreeMap<jai_semantic_model::MetadataOwnerId, &'a jai_codetree::CodeTreeStore>,
    ) -> Self {
        if let CodeReadSource::Store {
            owners: selected, ..
        } = &mut self.source
        {
            *selected = Some(owners);
        }
        self
    }

    pub fn with_journal(
        mut self,
        journal: &'a jai_codetree::CodeTreeJournal,
    ) -> Result<Self, CodeTreeRuntimeError> {
        let CodeReadSource::Store {
            store,
            journal: selected,
            ..
        } = &mut self.source
        else {
            return Err(CodeTreeRuntimeError::InvalidValue);
        };
        let expected = jai_semantic_model::MetadataOwnerId::from(store.owner());
        let actual = jai_semantic_model::MetadataOwnerId::from(journal.owner());
        if !journal.authenticates_store(store) {
            return Err(CodeTreeRuntimeError::ForeignOwner { expected, actual });
        }
        *selected = Some(journal);
        Ok(self)
    }

    fn store_for(
        &self,
        owner: jai_semantic_model::MetadataOwnerId,
    ) -> Result<&'a jai_codetree::CodeTreeStore, CodeTreeRuntimeError> {
        let CodeReadSource::Store { store, owners, .. } = &self.source else {
            return Err(CodeTreeRuntimeError::InvalidValue);
        };
        if let Some(owners) = owners {
            let store = owners
                .get(&owner)
                .copied()
                .ok_or(CodeTreeRuntimeError::InvalidValue)?;
            return authenticated_code_store(store, owner);
        }
        authenticated_code_store(store, owner)
    }

    pub(super) fn stamp_node(
        &self,
        value: CodeValue,
        handle: jai_codetree::CodeNodeHandle,
    ) -> CodeValue {
        owned_node(value.owner(), handle)
    }

    fn view_owned(
        &self,
        owner: jai_semantic_model::MetadataOwnerId,
        version: jai_codetree::CodeTreeVersion,
    ) -> Result<&jai_codetree::CodeTree, CodeTreeRuntimeError> {
        if let CodeReadSource::Graph(graph) = self.source {
            return graph
                .tree(owner.into(), version)
                .map(jai_codetree::PublishedCodeTree::tree)
                .ok_or(CodeTreeRuntimeError::StaleHandle(version));
        }
        let store = self.store_for(owner)?;
        if let CodeReadSource::Store {
            journal: Some(journal),
            ..
        } = &self.source
            && owner == journal.owner().into()
        {
            if !journal.authenticates_store(store) {
                return Err(CodeTreeRuntimeError::ForeignOwner {
                    expected: journal.owner().into(),
                    actual: store.owner().into(),
                });
            }
            if journal.base_version() != version {
                return Err(CodeTreeRuntimeError::ForeignHandle {
                    expected: journal.base_version(),
                    actual: version,
                });
            }
            return Ok(journal.tree());
        }
        store
            .live(version)
            .ok_or(CodeTreeRuntimeError::StaleHandle(version))
    }

    pub(super) fn referenced_node(
        &self,
        source: CodeValue,
        reference: jai_codetree::CodeNodeReference,
    ) -> Result<Option<CodeValue>, CodeTreeRuntimeError> {
        let value = match reference {
            jai_codetree::CodeNodeReference::Local(node) => {
                let (tree, source_handle) = self.projection(source)?;
                tree.node(node).map_err(map_code_tree_error)?;
                owned_node(source.owner(), jai_codetree::CodeNodeHandle {
                    version: source_handle.version,
                    node,
                })
            },
            jai_codetree::CodeNodeReference::Owned { owner, handle } => {
                let owner = jai_semantic_model::MetadataOwnerId(owner.0);
                let tree = if owner == source.owner() && handle.version == source.node().version {
                    Some(self.view_owned(owner, handle.version)?)
                } else {
                    let (store, owners) = match &self.source {
                        CodeReadSource::Graph(graph) => {
                            let Some(tree) = graph.tree(owner.into(), handle.version) else {
                                return Ok(None);
                            };
                            tree.node(handle.node).map_err(map_code_tree_error)?;
                            return Ok(Some(owned_node(owner, handle)));
                        },
                        CodeReadSource::Store { store, owners, .. } => (*store, *owners),
                    };
                    let store = match owners {
                        Some(owners) => match owners.get(&owner) {
                            Some(store) => authenticated_code_store(store, owner)?,
                            None => return Ok(None),
                        },
                        None if owner == store.owner().into() => store,
                        None => return Ok(None),
                    };
                    store.live(handle.version)
                };
                let Some(tree) = tree else {
                    return Ok(None);
                };
                tree.node(handle.node).map_err(map_code_tree_error)?;
                owned_node(owner, handle)
            },
        };
        Ok(Some(value))
    }

    pub(super) fn projection(
        &self,
        value: CodeValue,
    ) -> Result<(&jai_codetree::CodeTree, jai_codetree::CodeNodeHandle), CodeTreeRuntimeError> {
        let handle = value.node();
        let view = self.view_owned(value.owner(), handle.version)?;
        view.node(handle.node).map_err(map_code_tree_error)?;
        Ok((view, handle))
    }

    pub(super) fn node_projection(
        &self,
        value: CodeValue,
    ) -> Result<(&jai_codetree::CodeTree, jai_codetree::CodeNodeHandle), CodeTreeRuntimeError> {
        if !matches!(value, CodeValue::Node(_)) {
            return Err(CodeTreeRuntimeError::InvalidValue);
        }
        self.projection(value)
    }

    /// The tree a `Code` value names.
    fn code_view(&self, value: CodeValue) -> Result<&jai_codetree::CodeTree, CodeTreeRuntimeError> {
        let CodeValue::Code(code) = value else {
            return Err(CodeTreeRuntimeError::InvalidValue);
        };
        let view = self.view_owned(code.owner, code.handle.version)?;
        view.check_root(code.handle.root)
            .map_err(map_code_tree_error)?;
        Ok(view)
    }

    pub fn materialize(
        &self,
        version: jai_codetree::CodeTreeVersion,
    ) -> Result<CodeValue, CodeTreeRuntimeError> {
        let owner = match &self.source {
            CodeReadSource::Store { store, .. } => store.owner().into(),
            CodeReadSource::Graph(graph) => graph.primary().owner().into(),
        };
        let view = self.view_owned(owner, version)?;
        Ok(owned_code(owner, jai_codetree::CodeHandle {
            version: view.version,
            root: view.root,
        }))
    }

    pub fn node(&self, value: CodeValue) -> Result<&jai_codetree::CodeNode, CodeTreeRuntimeError> {
        let (view, handle) = self.projection(value)?;
        view.node(handle.node).map_err(map_code_tree_error)
    }

    pub fn enclosing_load(
        &self,
        value: CodeValue,
    ) -> Result<Option<CodeValue>, CodeTreeRuntimeError> {
        let Some(reference) = self.node(value)?.enclosing_load else {
            return Ok(None);
        };
        self.referenced_node(value, reference)
    }

    pub(super) fn node_of_kind(
        &self,
        value: CodeValue,
        kind: jai_codetree::CodeNodeKind,
    ) -> Result<&jai_codetree::CodeNode, CodeTreeRuntimeError> {
        let (view, handle) = self.projection(value)?;
        view.node_of_kind(handle.node, kind)
            .map_err(map_code_tree_error)
    }

    pub fn snapshot(
        &self,
        value: CodeValue,
    ) -> Result<jai_codetree::CodeNodeSnapshot, CodeTreeRuntimeError> {
        let (view, handle) = self.projection(value)?;
        view.snapshot(handle.node).map_err(map_code_tree_error)
    }

    pub fn cast_node(
        &self,
        value: CodeValue,
        expected: jai_codetree::CodeNodeKind,
    ) -> Result<CodeValue, CodeTreeRuntimeError> {
        let (view, handle) = self.node_projection(value)?;
        let node = view.node(handle.node).map_err(map_code_tree_error)?;
        if !node.kind.can_cast_to(&expected) {
            return Err(map_code_tree_error(
                jai_codetree::CodeTreeError::WrongNodeKind {
                    node: handle.node,
                    expected,
                    actual: node.kind.clone(),
                },
            ));
        }
        Ok(self.stamp_node(value, handle))
    }

    pub fn children(&self, value: CodeValue) -> Result<Vec<CodeValue>, CodeTreeRuntimeError> {
        let (view, handle) = self.projection(value)?;
        view.child_handles(handle.node)
            .map(|children| {
                children
                    .into_iter()
                    .map(|handle| self.stamp_node(value, handle))
                    .collect()
            })
            .map_err(map_code_tree_error)
    }

    pub fn child_by_role(
        &self,
        value: CodeValue,
        role: jai_codetree::CodeChildRole,
    ) -> Result<Option<CodeValue>, CodeTreeRuntimeError> {
        let (view, handle) = self.node_projection(value)?;
        let node = view.node(handle.node).map_err(map_code_tree_error)?;
        let role = node.kind.schema_child_role(role);
        if !role.valid_for(&node.kind) {
            return Err(CodeTreeRuntimeError::InvalidValue);
        }
        Ok(node
            .child(role)
            .map(|child| self.stamp_node(value, view.handle(child))))
    }

    pub fn block_members(&self, value: CodeValue) -> Result<Vec<CodeValue>, CodeTreeRuntimeError> {
        self.block_children(value, true)
    }

    pub fn block_statements(
        &self,
        value: CodeValue,
    ) -> Result<Vec<CodeValue>, CodeTreeRuntimeError> {
        self.block_children(value, false)
    }

    fn block_children(
        &self,
        value: CodeValue,
        members: bool,
    ) -> Result<Vec<CodeValue>, CodeTreeRuntimeError> {
        let (view, handle) = self.projection(value)?;
        let block = view
            .node_of_kind(handle.node, jai_codetree::CodeNodeKind::Block)
            .map_err(map_code_tree_error)?;
        Ok(block
            .children_with(|role| {
                matches!(
                    (members, role),
                    (true, jai_codetree::CodeChildRole::BlockMember(_))
                        | (false, jai_codetree::CodeChildRole::BlockStatement(_))
                )
            })
            .map(|child| self.stamp_node(value, view.handle(child)))
            .collect())
    }

    pub fn preorder(&self, value: CodeValue) -> Result<Vec<CodeValue>, CodeTreeRuntimeError> {
        self.code_view(value)?
            .preorder()
            .map(|nodes| {
                nodes
                    .into_iter()
                    .map(|handle| self.stamp_node(value, handle))
                    .collect()
            })
            .map_err(map_code_tree_error)
    }

    pub fn postorder(&self, value: CodeValue) -> Result<Vec<CodeValue>, CodeTreeRuntimeError> {
        self.code_view(value)?
            .postorder()
            .map(|nodes| {
                nodes
                    .into_iter()
                    .map(|handle| self.stamp_node(value, handle))
                    .collect()
            })
            .map_err(map_code_tree_error)
    }

    /// Public compiler boundary equivalent of `compiler_get_nodes`: return the
    /// root node and its deterministic, identity-deduplicated postorder.
    pub fn get_nodes(
        &self,
        value: CodeValue,
    ) -> Result<(CodeValue, Vec<CodeValue>), CodeTreeRuntimeError> {
        let root = match value {
            CodeValue::Code(code) => owned_node(code.owner, jai_codetree::CodeNodeHandle {
                version: code.handle.version,
                node: code.handle.root,
            }),
            _ => return Err(CodeTreeRuntimeError::InvalidValue),
        };
        let nodes = self.postorder(value)?;
        Ok((root, nodes))
    }

    pub fn stringify(&self, value: CodeValue) -> Result<String, CodeTreeRuntimeError> {
        let (view, handle) = self.projection(value)?;
        view.render_node(handle.node).map_err(map_code_tree_error)
    }

    pub fn stringify_bytes(&self, value: CodeValue) -> Result<Vec<u8>, CodeTreeRuntimeError> {
        let (view, handle) = self.projection(value)?;
        view.render_bytes(handle.node).map_err(map_code_tree_error)
    }

    /// One-based start and end coordinates from retained syntax, if present.
    pub fn source_span(
        &self,
        value: CodeValue,
    ) -> Result<Option<CodeSourceSpan>, CodeTreeRuntimeError> {
        let (view, handle) = self.node_projection(value)?;
        let Some(source) = view
            .source_coordinates(handle.node)
            .map_err(|_| CodeTreeRuntimeError::InvalidValue)?
        else {
            return Ok(None);
        };
        Ok(Some((
            source.file,
            i64::from(source.start.line) + 1,
            i64::from(source.start.column) + 1,
            i64::from(source.end.line) + 1,
            i64::from(source.end.column) + 1,
        )))
    }

    /// Resolve filenames from the node's actual immutable source backing.
    /// Fresh syntax has no filename until admission.
    pub fn source_filename(
        &self,
        value: CodeValue,
        ambient_source_name: Option<&str>,
    ) -> Result<Vec<u8>, CodeTreeRuntimeError> {
        let (view, handle) = self.node_projection(value)?;
        let node = view.node(handle.node).map_err(map_code_tree_error)?;
        let Some((source_name, is_local)) = view.presentation_name(handle.node) else {
            return Ok(Vec::new());
        };
        if let Some(name) = source_name.filter(|name| !name.is_empty()) {
            return Ok(name.to_vec());
        }
        let journal_local = matches!(&self.source, CodeReadSource::Store { journal: Some(journal), .. }
            if node.source.retained_source().is_some_and(|(pin, original)|
                pin.owner() == journal.owner() && pin.version() == journal.base_version()
                && pin.tree().presentation_name(original).is_some_and(|(_, local)| local)));
        if (is_local || journal_local)
            && let Some(name) = ambient_source_name
        {
            return Ok(name.as_bytes().to_vec());
        }
        Ok(node.source.location().map_or_else(Vec::new, |source| {
            format!("file_{}.jai", source.file.0).into_bytes()
        }))
    }

    /// Read-only projection of a materialized root node. Publishing a new
    /// revision belongs to the mutable VM boundary.
    pub fn get_code(&self, value: CodeValue) -> Result<CodeValue, CodeTreeRuntimeError> {
        let (view, handle) = self.node_projection(value)?;
        view.check_root(handle.node).map_err(map_code_tree_error)?;
        let owner = value.owner();
        Ok(owned_code(owner, jai_codetree::CodeHandle {
            version: view.version,
            root: view.root,
        }))
    }

    pub fn kind(&self, value: CodeValue) -> Result<String, CodeTreeRuntimeError> {
        let (view, handle) = self.node_projection(value)?;
        let node = view.node(handle.node).map_err(map_code_tree_error)?;
        Ok(node.kind.jai_code_node_kind_name().into())
    }

    pub fn kind_value(&self, value: CodeValue) -> Result<u64, CodeTreeRuntimeError> {
        let node = self.node(value)?;
        Ok(u64::from(node.kind.jai_code_node_kind_value()))
    }

    /// The source-backed graph's serial is its stable node index
    /// within this exact CodeTree image.
    pub fn node_serial(&self, value: CodeValue) -> Result<u64, CodeTreeRuntimeError> {
        Ok(u64::from(self.node(value)?.id.0))
    }

    pub fn node_flags(
        &self,
        value: CodeValue,
    ) -> Result<jai_codetree::CodeNodeFlags, CodeTreeRuntimeError> {
        Ok(self.node(value)?.flags)
    }

    /// `Code_Node.type` is schema `*Type_Info`. Live nodes carry a stamped
    /// published image id when sema knew a real type; otherwise `Null`.
    /// Never invent a Type/TypeInfo from syntax form or a name — that path
    /// made compile-only tests pass while runtime field reads stayed wrong.
    pub fn type_value(
        &self,
        value: CodeValue,
    ) -> Result<Option<jai_semantic_model::TypeInfoId>, CodeTreeRuntimeError> {
        let node = self.node(value)?;
        Ok(node.type_info_id)
    }
}
