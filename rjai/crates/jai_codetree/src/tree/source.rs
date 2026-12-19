//! Source and lexical reads through the actual node origin, never its new parent.

use super::*;
use crate::node_source::{PresentationBackingKey, ResolvedPresentation};
use crate::{CodePresentation, CodePresentationSlot, CodeSyntaxSource};

impl crate::PublishedCodeTree {
    /// Retain the exact published origin of one lexical occurrence. A composite
    /// graph follows node-owned pins; fresh or transferred syntax stays unbound.
    pub fn lexical_pin(
        &self,
        node: CodeNodeId,
    ) -> Result<Option<(Self, CodeNodeId)>, CodeTreeError> {
        let mut current = self.clone();
        let mut node = node;
        loop {
            if let Some((source, original)) = current.node(node)?.source.retained_source() {
                let source = source.clone();
                node = original;
                current = source;
                continue;
            }
            let bound = current.tree().lexical_origin(node).is_some();
            return Ok(bound.then_some((current, node)));
        }
    }
}

impl CodeTree {
    /// Assemble graph syntax with node-owned origins. Validation and store
    /// publication remain separate fallible boundaries.
    pub fn from_syntax(root: CodeNodeId, nodes: Vec<CodeNode>) -> Result<Self, CodeTreeError> {
        let kind = &nodes
            .get(root.0 as usize)
            .ok_or(CodeTreeError::UnknownNode(root))?
            .kind;
        let classification = match kind {
            CodeNodeKind::Declaration | CodeNodeKind::CompoundDeclaration => {
                CodeClassification::Declaration
            },
            CodeNodeKind::ProcedureHeader => CodeClassification::ProcedureHeader,
            CodeNodeKind::ProcedureBody => CodeClassification::ProcedureBody,
            CodeNodeKind::Block => CodeClassification::Block,
            CodeNodeKind::Type | CodeNodeKind::TypeInstantiation => CodeClassification::Type,
            CodeNodeKind::If
            | CodeNodeKind::Case
            | CodeNodeKind::While
            | CodeNodeKind::For
            | CodeNodeKind::Return
            | CodeNodeKind::Break
            | CodeNodeKind::Continue
            | CodeNodeKind::Remove
            | CodeNodeKind::Defer
            | CodeNodeKind::Using
            | CodeNodeKind::PushContext => CodeClassification::Statement,
            CodeNodeKind::Extension { .. } => CodeClassification::Unknown,
            _ => CodeClassification::Expression,
        };
        let mut tree = Self {
            root,
            nodes,
            source: Default::default(),
            presentation_buffer: None,
            source_name: None,
            capture_scope: None,
            capture_origin: None,
            descriptor_capture: None,
            capture_bindings: crate::CapturedCodeEnvironment::default(),
            semantic_expression_ids: BTreeMap::new(),
            semantic_hir_owner: None,
            expression_node_ids: Vec::new(),
            flat_occurrences: Default::default(),
            classification,
            root_type: None,
            schema_version: CODE_SCHEMA_VERSION,
            version: CodeTreeVersion(0),
        };
        let presentations = tree
            .nodes
            .iter()
            .filter_map(|node| {
                if !matches!(node.presentation, CodePresentation::Parsed)
                    || matches!(node.source, CodeSyntaxSource::Authored { .. })
                {
                    return None;
                }
                Some((|| {
                    let slots = match node
                        .source
                        .resolved_presentation(&tree, node.id)
                        .ok_or(CodeTreeError::MissingPresentationSource(node.id))?
                    {
                        ResolvedPresentation::Transferred(source) => match &source.slots {
                            crate::node_source::OriginalPresentationSlots::Available(slots) => {
                                slots.clone()
                            },
                            crate::node_source::OriginalPresentationSlots::Missing(node) => {
                                return Err(CodeTreeError::MissingPresentationSource(*node));
                            },
                        },
                        ResolvedPresentation::Tree(source, original) => {
                            source.presentation_slots(original)?
                        },
                    };
                    let presentation = if source_slots_match(&node.child_edges, &slots) {
                        CodePresentation::SourceSlots(slots)
                    } else {
                        CodePresentation::Synthesized
                    };
                    Ok((node.id, presentation))
                })())
            })
            .collect::<Result<Vec<_>, CodeTreeError>>()?;
        for (id, presentation) in presentations {
            tree.nodes[id.0 as usize].presentation = presentation;
        }
        Ok(tree)
    }

    /// Actual diagnostic provenance, absent for genuinely fresh syntax.
    pub fn source_location(&self, node: CodeNodeId) -> Option<&crate::CodeSource> {
        self.nodes.get(node.0 as usize)?.source.location()
    }

    /// Immutable bytes owning this node's presentation coordinates.
    pub fn source_backing(&self, node: CodeNodeId) -> Option<&[u8]> {
        self.source_text(node).map(crate::CodeSourceText::as_slice)
    }

    fn source_text(&self, node: CodeNodeId) -> Option<&crate::CodeSourceText> {
        match self
            .nodes
            .get(node.0 as usize)?
            .source
            .resolved_presentation(self, node)?
        {
            ResolvedPresentation::Transferred(source) => Some(&source.buffer.bytes),
            ResolvedPresentation::Tree(tree, _) => Some(&tree.source),
        }
    }

    /// Resolve a node's range in its own immutable text, not the current
    /// graph's root or a backing with the same filename. Unbound syntax has
    /// no range; a range whose backing cannot resolve is an error.
    pub fn source_coordinates(
        &self,
        node: CodeNodeId,
    ) -> Result<Option<CodeSourceCoordinates>, CodeTreeError> {
        let Some(source) = self.node(node)?.source.location() else {
            return Ok(None);
        };
        let backing = self
            .source_text(node)
            .ok_or(CodeTreeError::MissingPresentationSource(node))?;
        let lines = backing.lines();
        Ok(Some(CodeSourceCoordinates {
            file: source.file,
            start: lines.position(source.range.start),
            end: lines.position(source.range.end.saturating_sub(1).max(source.range.start)),
        }))
    }

    pub(crate) fn presentation_backing_key(
        &self,
        node: CodeNodeId,
    ) -> Option<PresentationBackingKey> {
        match self
            .nodes
            .get(node.0 as usize)?
            .source
            .resolved_presentation(self, node)?
        {
            ResolvedPresentation::Transferred(source) => Some(PresentationBackingKey::Buffer(
                std::sync::Arc::as_ptr(&source.buffer),
            )),
            ResolvedPresentation::Tree(tree, _) => Some(PresentationBackingKey::Tree(tree)),
        }
    }

    /// Original filename for presentation and whether it belongs to this tree.
    ///
    /// `None` means no presentation backing; an absent filename inside `Some`
    /// remains distinct and permits a caller's local-name fallback only when
    /// the returned Boolean is true.
    pub fn presentation_name(&self, node: CodeNodeId) -> Option<(Option<&[u8]>, bool)> {
        let source = &self.nodes.get(node.0 as usize)?.source;
        match source.resolved_presentation(self, node)? {
            ResolvedPresentation::Transferred(source) => {
                Some((source.buffer.source_name.as_deref(), false))
            },
            ResolvedPresentation::Tree(tree, _) => {
                Some((tree.source_name.as_deref(), std::ptr::eq(tree, self)))
            },
        }
    }

    /// Exact original lexical/capture source of one syntax identity.
    /// New and transferred syntax is unbound until source admission.
    pub fn lexical_origin(&self, node: CodeNodeId) -> Option<(&CodeTree, CodeNodeId)> {
        self.nodes.get(node.0 as usize)?.source.lexical(self, node)
    }

    /// The original flat parser occurrence, found through its exact lexical
    /// holder. Equal bytes, synthetic and wire graphs do not mint provenance.
    /// Mutation of spelling does not change the original source occurrence.
    pub fn authored_occurrence(
        &self,
        node: CodeNodeId,
    ) -> Option<crate::AuthoredSyntaxOccurrence<'_>> {
        let (holder, node) = self.lexical_origin(node)?;
        holder.flat_occurrences.occurrence(&holder.source, node)
    }

    /// Captured values belong to each node's original source, not whichever
    /// graph root now contains it.
    pub fn capture_environment_for(
        &self,
        node: CodeNodeId,
    ) -> Option<&crate::CapturedCodeEnvironment> {
        self.lexical_origin(node)
            .map(|(source, _)| &source.capture_bindings)
    }

    /// Reach retained capture inputs once per actual source revision. This is
    /// the semantic-input closure of a composite graph, not a mutable catalogue.
    pub fn visit_capture_environments(
        &self,
        mut visit: impl FnMut(&crate::CapturedCodeEnvironment),
    ) {
        self.try_visit_capture_environments(|environment| {
            visit(environment);
            Ok::<_, std::convert::Infallible>(())
        })
        .unwrap_or_else(|never| match never {});
    }

    /// Fallible capture-input closure read. Ownership refusals stop traversal
    /// instead of being converted into missing captured values.
    pub fn try_visit_capture_environments<E>(
        &self,
        mut visit: impl FnMut(&crate::CapturedCodeEnvironment) -> Result<(), E>,
    ) -> Result<(), E> {
        visit(&self.capture_bindings)?;
        let mut visited = BTreeSet::new();
        for node in &self.nodes {
            if let Some((source, _)) = node.source.retained_source()
                && visited.insert(source.revision_identity())
            {
                visit(&source.capture_bindings)?;
            }
        }
        Ok(())
    }

    /// Snapshot the real parent-owned occurrence slots before editing edges.
    pub fn presentation_slots(
        &self,
        node: CodeNodeId,
    ) -> Result<Vec<CodePresentationSlot>, CodeTreeError> {
        let value = self.node(node)?;
        match &value.presentation {
            CodePresentation::SourceSlots(slots) => Ok(slots.clone()),
            CodePresentation::Synthesized | CodePresentation::GroupedToken(_) => Ok(Vec::new()),
            CodePresentation::Parsed => value
                .child_edges
                .iter()
                .map(|edge| {
                    let range = self
                        .source_location(edge.node)
                        .ok_or(CodeTreeError::MissingPresentationSource(edge.node))?
                        .range;
                    Ok(CodePresentationSlot {
                        role: edge.role,
                        range,
                    })
                })
                .collect(),
        }
    }

    /// Parsed children carry their own locations. After editing, slots belong
    /// to the parent and follow roles, not positions or child identities.
    pub(super) fn children_with_ranges<'a>(
        &'a self,
        node: &'a CodeNode,
    ) -> impl Iterator<Item = (&'a crate::CodeNodeChild, Result<TextRange, CodeTreeError>)> {
        let mut reordered = BTreeMap::new();
        if let CodePresentation::SourceSlots(slots) = &node.presentation
            && !slots
                .iter()
                .map(|slot| slot.role)
                .eq(node.child_edges.iter().map(|edge| edge.role))
        {
            for slot in slots {
                reordered.entry(slot.role).or_insert(slot.range);
            }
        }
        node.child_edges
            .iter()
            .enumerate()
            .map(move |(index, edge)| {
                let range = match &node.presentation {
                    CodePresentation::SourceSlots(slots) => if reordered.is_empty() {
                        slots.get(index).map(|slot| slot.range)
                    } else {
                        reordered.get(&edge.role).copied()
                    }
                    .ok_or(CodeTreeError::MissingPresentationSource(node.id)),
                    CodePresentation::Parsed => self
                        .source_location(edge.node)
                        .map(|source| source.range)
                        .ok_or(CodeTreeError::MissingPresentationSource(edge.node)),
                    CodePresentation::Synthesized | CodePresentation::GroupedToken(_) => {
                        Err(CodeTreeError::MissingPresentationSource(node.id))
                    },
                };
                (edge, range)
            })
    }

    pub(super) fn source_text_for(&self, node: CodeNodeId, range: TextRange) -> String {
        self.source_backing(node)
            .and_then(|source| source.get(range.start as usize..range.end as usize))
            .map(|source| String::from_utf8_lossy(source).into_owned())
            .unwrap_or_default()
    }

    pub(super) fn source_render_bytes<const UTF8: bool>(
        &self,
        node: CodeNodeId,
        range: TextRange,
    ) -> std::borrow::Cow<'_, [u8]> {
        let source = self
            .source_backing(node)
            .and_then(|bytes| bytes.get(range.start as usize..range.end as usize))
            .unwrap_or_default();
        // Insert into the owning header gaps, before recursive rendering computes
        // offsets for edited children. No node changes its backing or coordinates.
        if let crate::CodeNodeData::ProcedureHeader {
            abi,
            detached: Some((count, results)),
        } = &self.nodes[node.0 as usize].metadata
        {
            let mut bytes = source.to_vec();
            // Right-to-left so the offsets always refer to the unedited gap.
            let grouped = results.start < results.end;
            if let Some(at) = results.end.checked_sub(range.start).map(|p| p as usize)
                && at <= bytes.len()
            {
                let suffix = abi.iter().take(*count).flat_map(|m| m.spelling().bytes());
                bytes.splice(at..at, grouped.then_some(b')').into_iter().chain(suffix));
            }
            if grouped
                && let Some(at) = results.start.checked_sub(range.start).map(|p| p as usize)
                && at <= source.len()
            {
                bytes.insert(at, b'(');
            }
            return std::borrow::Cow::Owned(
                super::render::render_bytes_for::<UTF8>(&bytes).into_owned(),
            );
        }
        super::render::render_bytes_for::<UTF8>(source)
    }

    /// Whether this node still belongs to this tree's parser-issued backing.
    pub(super) fn is_local_parsed_source(&self, node: CodeNodeId) -> bool {
        self.nodes
            .get(node.0 as usize)
            .is_some_and(|node| matches!(node.source, CodeSyntaxSource::Authored { .. }))
    }
}

/// Edited edges need not be stored in source order. The common unchanged
/// sequence needs no index; otherwise match roles once for the whole parent.
pub(super) fn source_slots_match(
    edges: &[crate::CodeNodeChild],
    slots: &[CodePresentationSlot],
) -> bool {
    if edges.len() != slots.len() {
        return false;
    }
    if edges
        .iter()
        .map(|edge| edge.role)
        .eq(slots.iter().map(|slot| slot.role))
    {
        return true;
    }
    let roles = slots.iter().map(|slot| slot.role).collect::<BTreeSet<_>>();
    edges.iter().all(|edge| roles.contains(&edge.role))
}
