use super::*;

impl CodeTree {
    /// Classify one actual child edge using its enclosing syntax occurrence.
    ///
    /// Shared nodes may have different roles through different incoming edges.
    /// This describes syntax only and does not issue a binding or source use.
    ///
    /// # Errors
    ///
    /// Returns an error if a compound target list lacks its property node.
    pub fn child_occurrence_role(
        &self,
        parent: &CodeNode,
        parent_role: CodeOccurrenceRole,
        edge: &crate::CodeNodeChild,
    ) -> Result<CodeOccurrenceRole, CodeTreeError> {
        use crate::{CodeArgumentModifier as Modifier, CodeChildRole as Role, CodeNodeData};

        if parent_role == CodeOccurrenceRole::Description {
            return Ok(CodeOccurrenceRole::Description);
        }
        let role = match edge.role {
            Role::CallArgumentName(_)
            | Role::ReturnArgumentName(_)
            | Role::ForValueIdentifier
            | Role::ForIndexIdentifier
            | Role::LoopControlTarget
            | Role::UsingFilter(_) => CodeOccurrenceRole::SyntaxName,
            Role::BinaryRight
                if parent.kind == CodeNodeKind::BinaryOperator
                    && parent.operator_type == Some(u32::from(b'.')) =>
            {
                CodeOccurrenceRole::SyntaxName
            },
            Role::TypeValuedExpression
                if matches!(&parent.metadata, CodeNodeData::TypeInstantiation {
                    poly: Some(_),
                    ..
                }) =>
            {
                CodeOccurrenceRole::SyntaxName
            },
            Role::StructLiteralArgument(_) => CodeOccurrenceRole::StructArgument,
            Role::BinaryLeft
                if parent_role == CodeOccurrenceRole::StructArgument
                    && parent.kind == CodeNodeKind::BinaryOperator
                    && parent.operator_type == Some(u32::from(b'=')) =>
            {
                CodeOccurrenceRole::SyntaxName
            },
            Role::CompoundAssignment if parent.kind == CodeNodeKind::CompoundDeclaration => {
                let properties = parent
                    .child(Role::CompoundProperties)
                    .ok_or(CodeTreeError::InvalidArgumentsNode(parent.id))?;
                let properties = self.node(properties)?;
                let inherited = if parent
                    .operator_type
                    .and_then(jai_parse::compiler_operator_type_spelling)
                    .is_some_and(|operator| operator == "=")
                    && properties.child(Role::DeclarationType).is_none()
                {
                    Modifier::Assign
                } else {
                    Modifier::Declare
                };
                CodeOccurrenceRole::CompoundTargets(inherited)
            },
            Role::AggregateElement(_) => match parent_role {
                CodeOccurrenceRole::CompoundTargets(inherited) => {
                    let modifier = match edge.modifier {
                        Modifier::None => inherited,
                        modifier => modifier,
                    };
                    if modifier == Modifier::Declare {
                        CodeOccurrenceRole::SyntaxName
                    } else {
                        CodeOccurrenceRole::Expression
                    }
                },
                _ => CodeOccurrenceRole::Expression,
            },
            _ => CodeOccurrenceRole::Expression,
        };
        Ok(role)
    }

    /// Read a loop transfer's selected target from its syntax edge.
    ///
    /// # Errors
    ///
    /// Refuses a missing transfer node or a target that is not a named
    /// identifier. This never reconstructs a target from source positions.
    pub fn loop_control_target(
        &self,
        id: CodeNodeId,
    ) -> Result<CodeLoopControlTarget<'_>, CodeTreeError> {
        let node = self.node(id)?;
        if !matches!(
            node.kind,
            CodeNodeKind::Break | CodeNodeKind::Continue | CodeNodeKind::Remove
        ) {
            return Err(CodeTreeError::NotLoopControl(id));
        }
        let Some(target) = node.child(crate::CodeChildRole::LoopControlTarget) else {
            return Ok(CodeLoopControlTarget::Nearest);
        };
        let target_node = self.node_of_kind(target, CodeNodeKind::Ident)?;
        if target_node.text.as_deref().is_none_or(str::is_empty) {
            return Err(CodeTreeError::InvalidNamedNode(target));
        }
        Ok(CodeLoopControlTarget::Named(target_node))
    }

    pub fn node(&self, id: CodeNodeId) -> Result<&CodeNode, CodeTreeError> {
        self.nodes
            .get(id.0 as usize)
            .ok_or(CodeTreeError::UnknownNode(id))
    }

    pub fn node_of_kind(
        &self,
        id: CodeNodeId,
        expected: CodeNodeKind,
    ) -> Result<&CodeNode, CodeTreeError> {
        let node = self.node(id)?;
        if node.kind != expected
            && !(expected == CodeNodeKind::BinaryOperator && node.kind == CodeNodeKind::Subscript)
        {
            return Err(CodeTreeError::WrongNodeKind {
                node: id,
                expected,
                actual: node.kind.clone(),
            });
        }
        Ok(node)
    }

    /// Accept `root` as this tree's root, as a `Code` handle names it.
    pub fn check_root(&self, root: CodeNodeId) -> Result<(), CodeTreeError> {
        if root != self.root {
            return Err(CodeTreeError::RootMismatch {
                expected: self.root,
                actual: root,
            });
        }
        Ok(())
    }

    /// The handle naming `node` in this revision.
    pub fn handle(&self, node: CodeNodeId) -> CodeNodeHandle {
        CodeNodeHandle {
            version: self.version,
            node,
        }
    }

    pub fn child_handles(&self, id: CodeNodeId) -> Result<Vec<CodeNodeHandle>, CodeTreeError> {
        Ok(self
            .node(id)?
            .child_edges
            .iter()
            .map(|edge| self.handle(edge.node))
            .collect())
    }

    pub fn snapshot(&self, id: CodeNodeId) -> Result<CodeNodeSnapshot, CodeTreeError> {
        let node = self.node(id)?;
        Ok(CodeNodeSnapshot {
            handle: self.handle(id),
            kind: node.kind.clone(),
            flags: node.flags,
            source: node.source.location().cloned(),
            syntax_context: node.source.syntax_context(),
            text: node.text.clone(),
            literal: node.literal.clone(),
            child_edges: node
                .child_edges
                .iter()
                .map(|edge| crate::CodeNodeChildHandle {
                    modifier: edge.modifier,
                    role: edge.role,
                    handle: self.handle(edge.node),
                })
                .collect(),
            enclosing_load: node.enclosing_load,
            operator_type: node.operator_type,
            type_info_id: node.type_info_id,
            metadata: node.metadata.clone(),
            procedure_call: node.procedure_call.clone(),
            procedure_flags: node.procedure_flags,
            procedure_argument_count: node.procedure_argument_count,
        })
    }

    /// Every node in schema order: preorder from the root. An editable graph
    /// may share a child, which is then listed once per edge reaching it; an
    /// edge back onto the current path is a cycle.
    pub fn preorder(&self) -> Result<Vec<CodeNodeHandle>, CodeTreeError> {
        let mut order = Vec::new();
        OwnedWalk::new(self).walk(
            self.root,
            |node| {
                order.push(self.handle(node.id));
                Ok(true)
            },
            |_| {},
        )?;
        Ok(order)
    }

    /// Every owned syntax node once, with children before their parent. Shared
    /// DAG edges retain their node identity; an owned edge cycle is rejected.
    pub fn postorder(&self) -> Result<Vec<CodeNodeHandle>, CodeTreeError> {
        self.postorder_from(self.root)
    }

    /// Traverse the owned syntax beneath an exact node in this revision.
    /// Shared children are returned once and an owned edge cycle is rejected.
    ///
    /// # Errors
    /// Returns an error for an invalid node, owned edge, or cycle.
    pub fn postorder_from(&self, root: CodeNodeId) -> Result<Vec<CodeNodeHandle>, CodeTreeError> {
        let mut order = Vec::new();
        let mut seen = jai_base::HashSet::default();
        OwnedWalk::new(self).walk(
            root,
            |node| Ok(seen.insert(node.id)),
            |id| order.push(self.handle(id)),
        )?;
        Ok(order)
    }

    /// Copy the subgraph rooted at `root` into a new tree with dense node ids.
    /// Preserves source ranges, capture scope, and classification. Cycles are
    /// rejected here because this is a materialization boundary. Shared children
    /// retain one syntax identity; non-owning links close without becoming children.
    pub fn extract_subgraph(&self, root: CodeNodeId) -> Result<Self, CodeTreeError> {
        self.extract_subgraph_with_source(root, None)
    }

    pub(crate) fn extract_subgraph_with_source(
        &self,
        root: CodeNodeId,
        published: Option<&crate::PublishedCodeTree>,
    ) -> Result<Self, CodeTreeError> {
        let mut nodes = Vec::new();
        let mut remap = BTreeMap::new();
        let mut walk = OwnedWalk::new(self);
        let mut pending = vec![root];
        let mut cursor = 0;
        while let Some(&next) = pending.get(cursor) {
            cursor += 1;
            walk.walk(
                next,
                |source| {
                    let id = source.id;
                    if remap.contains_key(&id) {
                        return Ok(false);
                    }
                    source.try_for_each_reference(|reference| {
                        if let CodeNodeReference::Local(id) = reference {
                            pending.push(id);
                        }
                        Ok::<_, CodeTreeError>(())
                    })?;
                    let mut node = source.clone();
                    if let Some(pin) = published {
                        node.source = pin.syntax_source(id)?;
                    }
                    if matches!(node.presentation, crate::CodePresentation::Parsed) {
                        node.presentation =
                            crate::CodePresentation::SourceSlots(self.presentation_slots(id)?);
                    }
                    node.id = CodeNodeId(nodes.len() as u32);
                    remap.insert(id, node.id);
                    nodes.push(node);
                    Ok(true)
                },
                |_| {},
            )?;
        }
        for node in &mut nodes {
            for edge in &mut node.child_edges {
                edge.node = remap[&edge.node];
            }
            node.metadata.remap_local_references(&remap);
            let Some(call) = node.procedure_call.as_mut() else {
                continue;
            };
            let resolved = call
                .resolved_procedure_expression
                .map(|reference| remap_call_reference(reference, &remap));
            let arguments = call
                .arguments_sorted
                .iter()
                .copied()
                .map(|reference| match reference {
                    Some(reference) => remap_call_reference(reference, &remap).map(Some),
                    None => Some(None),
                })
                .collect::<Option<Vec<_>>>();
            let expansion = call
                .macro_expansion_block
                .map(|reference| remap_call_reference(reference, &remap));
            if (call.resolved_procedure_expression.is_some() && resolved.flatten().is_none())
                || arguments.is_none()
                || (call.macro_expansion_block.is_some() && expansion.flatten().is_none())
            {
                node.procedure_call = None;
                continue;
            }
            call.resolved_procedure_expression = resolved.flatten();
            call.arguments_sorted = arguments.unwrap_or_default();
            call.macro_expansion_block = expansion.flatten();
        }
        let expression_node_ids = self
            .expression_node_ids
            .iter()
            .filter_map(|id| remap.get(id).copied())
            .collect();
        let semantic_expression_ids = self
            .semantic_expression_ids
            .iter()
            .filter_map(|(id, value)| remap.get(id).map(|mapped| (*mapped, *value)))
            .collect();
        let mut tree = Self {
            root: remap[&root],
            nodes,
            source: self.source.clone(),
            presentation_buffer: published
                .map(|pin| crate::GraphPresentationBacking::Issued(pin.clone()))
                .or_else(|| self.presentation_buffer.clone()),
            source_name: self.source_name.clone(),
            capture_scope: self.capture_scope,
            capture_origin: self.capture_origin,
            descriptor_capture: None,
            capture_bindings: self.capture_bindings.clone(),
            semantic_expression_ids,
            semantic_hir_owner: self.semantic_hir_owner,
            expression_node_ids,
            flat_occurrences: if published.is_some() {
                Default::default()
            } else {
                self.flat_occurrences.remap(&remap)
            },
            classification: self.classification,
            root_type: if root == self.root {
                self.root_type
            } else {
                None
            },
            schema_version: self.schema_version,
            version: CodeTreeVersion(0),
        };
        for node in &mut tree.nodes {
            node.enclosing_load = node
                .enclosing_load
                .and_then(|reference| remap_call_reference(reference, &remap));
        }
        tree.validate()?;
        Ok(tree)
    }
}

pub(super) fn remap_call_reference(
    reference: crate::CodeNodeReference,
    remap: &BTreeMap<CodeNodeId, CodeNodeId>,
) -> Option<crate::CodeNodeReference> {
    match reference {
        crate::CodeNodeReference::Local(node) => {
            Some(crate::CodeNodeReference::Local(*remap.get(&node)?))
        },
        crate::CodeNodeReference::Owned { .. } => Some(reference),
    }
}

/// Explicit owned-edge DFS. Check the active path *before* asking the client
/// whether it has already claimed this identity. This lets extraction reuse its
/// own dense remap, while preorder descends once per edge (even on a diamond).
pub(super) struct OwnedWalk<'a> {
    tree: &'a CodeTree,
    active: jai_base::HashSet<CodeNodeId>,
    stack: Vec<(CodeNodeId, usize)>,
}

impl<'a> OwnedWalk<'a> {
    pub(super) fn new(tree: &'a CodeTree) -> Self {
        Self {
            tree,
            active: Default::default(),
            stack: Vec::new(),
        }
    }
    pub(super) fn walk(
        &mut self,
        root: CodeNodeId,
        mut enter: impl FnMut(&CodeNode) -> Result<bool, CodeTreeError>,
        mut finish: impl FnMut(CodeNodeId),
    ) -> Result<(), CodeTreeError> {
        let mut next = Some(root);
        loop {
            if let Some(id) = next.take() {
                let node = self.tree.node(id)?;
                if self.active.contains(&id) {
                    return Err(CodeTreeError::Cycle(id));
                }
                if enter(node)? {
                    self.active.insert(id);
                    self.stack.push((id, 0));
                }
            }
            let Some((id, index)) = self.stack.last_mut() else {
                return Ok(());
            };
            if let Some(edge) = self.tree.nodes[id.0 as usize].child_edges.get(*index) {
                *index += 1;
                next = Some(edge.node);
            } else {
                finish(*id);
                self.active.remove(id);
                self.stack.pop();
            }
        }
    }
}
