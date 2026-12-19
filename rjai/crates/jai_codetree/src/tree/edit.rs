use super::*;

impl CodeTree {
    pub(super) fn node_mut(&mut self, id: CodeNodeId) -> Result<&mut CodeNode, CodeTreeError> {
        self.nodes
            .get_mut(id.0 as usize)
            .ok_or(CodeTreeError::UnknownNode(id))
    }

    pub fn set_identifier_name(
        &mut self,
        id: CodeNodeId,
        name: String,
    ) -> Result<bool, CodeTreeError> {
        let node = self.node_mut(id)?;
        if node.kind != CodeNodeKind::Ident {
            return Err(CodeTreeError::WrongNodeKind {
                node: id,
                expected: CodeNodeKind::Ident,
                actual: node.kind.clone(),
            });
        }
        if node.text.as_deref() == Some(name.as_str()) {
            return Ok(false);
        }
        node.text = Some(name);
        self.invalidate_metadata_from(id, true);
        Ok(true)
    }

    /// Respell a node; a literal's value follows its new spelling. A declaration
    /// owns its binder, not a second copy of its type and initializer children.
    pub fn set_text(
        &mut self,
        id: CodeNodeId,
        text: Option<String>,
    ) -> Result<bool, CodeTreeError> {
        if self.node(id)?.kind == CodeNodeKind::Declaration
            && let Some(spelling) = &text
        {
            // A whole declaration passed to the generic text editor supplies
            // only its binder. Read it once at the edit, never at projection.
            if spelling.contains(':') {
                let parsed = jai_parse::parse_outline(FileId(0), spelling.as_bytes());
                let (place, _) =
                    declaration_spelling(&parsed).ok_or(CodeTreeError::InvalidNamedNode(id))?;
                let range = parsed.tree.span(place);
                let name = jai_parse::identifier_continuation_text(
                    &spelling.as_bytes()[range.start as usize..range.end as usize],
                )
                .ok_or(CodeTreeError::InvalidNamedNode(id))?;
                return self.set_declaration_name(id, name.into_owned());
            }
            return self.set_declaration_name(id, spelling.clone());
        }
        let node = self.node_mut(id)?;
        let literal = (node.kind == CodeNodeKind::Literal)
            .then(|| {
                text.as_deref()
                    .map(|text| parse_literal(text.as_bytes(), None))
            })
            .flatten();
        if node.text == text && node.literal == literal {
            return Ok(false);
        }
        node.literal = literal;
        node.text = text;
        self.invalidate_metadata_from(id, true);
        Ok(true)
    }

    pub fn set_operator_type(&mut self, id: CodeNodeId, value: u32) -> Result<bool, CodeTreeError> {
        let compound = self.node(id)?.kind == CodeNodeKind::CompoundDeclaration;
        if !(compound && value == 0) && jai_parse::compiler_operator_type_spelling(value).is_none()
        {
            return Err(CodeTreeError::InvalidOperatorType { node: id, value });
        }
        let node = self.node_mut(id)?;
        if !matches!(
            &node.kind,
            CodeNodeKind::BinaryOperator
                | CodeNodeKind::UnaryOperator
                | CodeNodeKind::Subscript
                | CodeNodeKind::CompoundDeclaration
        ) {
            return Err(CodeTreeError::OperatorTypeOnNonOperator(id));
        }
        let value = if compound && value == 0 {
            None
        } else {
            Some(value)
        };
        if node.operator_type == value {
            return Ok(false);
        }
        node.operator_type = value;
        self.invalidate_metadata_from(id, true);
        Ok(true)
    }

    pub fn set_child_edges(
        &mut self,
        id: CodeNodeId,
        child_edges: Vec<crate::CodeNodeChild>,
    ) -> Result<bool, CodeTreeError> {
        for edge in &child_edges {
            self.node(edge.node)?;
        }
        let slots = self.presentation_slots(id)?;
        let before = self.node(id)?;
        let presentation = if !matches!(before.presentation, crate::CodePresentation::Synthesized)
            && super::source::source_slots_match(&child_edges, &slots)
            && same_modifiers(&before.child_edges, &child_edges)
        {
            crate::CodePresentation::SourceSlots(slots)
        } else {
            crate::CodePresentation::Synthesized
        };
        let node = self.node_mut(id)?;
        if node.child_edges == child_edges {
            return Ok(false);
        }
        node.child_edges = child_edges;
        node.presentation = presentation;
        self.invalidate_metadata_from(id, true);
        Ok(true)
    }

    /// Add a declaration member to a block and restore both named-list indices
    /// after placing the edge in source order.
    pub fn add_block_member(
        &mut self,
        block: CodeNodeId,
        member: CodeNodeId,
    ) -> Result<(), CodeTreeError> {
        let block_node = self.node(block)?;
        if block_node.kind != CodeNodeKind::Block {
            return Err(CodeTreeError::WrongNodeKind {
                node: block,
                expected: CodeNodeKind::Block,
                actual: block_node.kind.clone(),
            });
        }
        self.node(member)?;

        let mut child_edges = std::mem::take(&mut self.nodes[block.0 as usize].child_edges);
        child_edges.push(crate::CodeNodeChild {
            modifier: Default::default(),
            role: crate::CodeChildRole::BlockMember(0),
            node: member,
        });
        let shared_local = self.presentation_buffer.as_ref().and_then(|backing| {
            backing.matching_identity(&self.source, self.source_name.as_deref())
        });
        let same_backing = self.presentation_backing_key(block).is_some_and(|backing| {
            child_edges.iter().all(|edge| {
                self.presentation_backing_key(edge.node)
                    .is_some_and(|other| {
                        backing == other
                            || shared_local.is_some_and(|transferred| {
                                let local = crate::node_source::PresentationBackingKey::Tree(self);
                                (backing == local && other == transferred)
                                    || (other == local && backing == transferred)
                            })
                    })
            })
        });
        if same_backing {
            child_edges.sort_by_key(|edge| {
                let range = self
                    .source_location(edge.node)
                    .expect("source-backed occurrence")
                    .range;
                (range.start, range.end, edge.role.order_key())
            });
        }
        let mut member_index = 0;
        let mut statement_index = 0;
        for edge in &mut child_edges {
            edge.role = match edge.role {
                crate::CodeChildRole::BlockMember(_) => {
                    let role = crate::CodeChildRole::BlockMember(member_index);
                    member_index += 1;
                    role
                },
                crate::CodeChildRole::BlockStatement(_) => {
                    let role = crate::CodeChildRole::BlockStatement(statement_index);
                    statement_index += 1;
                    role
                },
                role => role,
            };
        }
        self.nodes[block.0 as usize].child_edges = child_edges;
        self.nodes[block.0 as usize].presentation = crate::CodePresentation::Synthesized;
        self.invalidate_metadata_from(block, true);
        Ok(())
    }

    /// Replace a syntax identity, preserving incoming occurrence slots even
    /// when the new node's source belongs to another immutable backing.
    pub(crate) fn replace(
        &mut self,
        id: CodeNodeId,
        replacement: CodeNode,
    ) -> Result<bool, CodeTreeError> {
        let current = self.node(id)?;
        if id != replacement.id {
            return Err(CodeTreeError::UnknownNode(id));
        }
        if *current == replacement {
            return Ok(false);
        }
        let parents = self
            .nodes
            .iter()
            .filter(|node| {
                matches!(node.presentation, crate::CodePresentation::Parsed)
                    && node.child_edges.iter().any(|edge| edge.node == id)
            })
            .map(|node| node.id)
            .collect::<Vec<_>>();
        for parent in parents {
            let slots = self.presentation_slots(parent)?;
            self.nodes[parent.0 as usize].presentation =
                crate::CodePresentation::SourceSlots(slots);
        }
        self.flat_occurrences.clear(id);
        self.nodes[id.0 as usize] = replacement;
        self.invalidate_metadata_from(id, true);
        Ok(true)
    }

    pub fn set_flags(
        &mut self,
        id: CodeNodeId,
        flags: CodeNodeFlags,
    ) -> Result<bool, CodeTreeError> {
        let node = self.node_mut(id)?;
        if node.flags == flags {
            return Ok(false);
        }
        node.flags = flags;
        self.invalidate_metadata_from(id, false);
        Ok(true)
    }

    pub fn set_literal_s64(&mut self, id: CodeNodeId, value: i64) -> Result<bool, CodeTreeError> {
        let Some(CodeLiteralValue::Number { .. }) = self.node(id)?.literal else {
            return Err(CodeTreeError::InvalidLiteral(id));
        };
        let text = value.to_string();
        self.replace_literal(
            id,
            CodeLiteralValue::Number {
                text: text.clone(),
                kind: jai_parse::NumberKind::DecimalInteger,
                s64: Some(value),
            },
            text,
        )
    }

    pub fn set_literal_string(
        &mut self,
        id: CodeNodeId,
        value: Vec<u8>,
    ) -> Result<bool, CodeTreeError> {
        if !matches!(self.node(id)?.literal, Some(CodeLiteralValue::String(_))) {
            return Err(CodeTreeError::InvalidLiteral(id));
        }
        let text = jai_parse::quote_string_literal(&value);
        self.replace_literal(id, CodeLiteralValue::String(value), text)
    }

    pub(super) fn replace_literal(
        &mut self,
        id: CodeNodeId,
        literal: CodeLiteralValue,
        text: String,
    ) -> Result<bool, CodeTreeError> {
        let node = self.node_mut(id)?;
        if node.literal.as_ref() == Some(&literal) && node.text.as_deref() == Some(text.as_str()) {
            return Ok(false);
        }
        node.literal = Some(literal);
        node.text = Some(text);
        self.invalidate_metadata_from(id, true);
        Ok(true)
    }

    /// Clear metadata owned by a changed node and every ancestor whose
    /// semantic projection includes that node. Descendants remain untouched:
    /// their exact identities still describe the same nodes. Flags alter the
    /// node's presentation, not the declaration it names.
    pub(crate) fn invalidate_metadata_from(
        &mut self,
        changed: CodeNodeId,
        declaration_identity_changed: bool,
    ) {
        let mut affected = BTreeSet::from([changed]);
        let mut pending = vec![changed];
        while let Some(child) = pending.pop() {
            let parents = self
                .nodes
                .iter()
                .filter(|node| node.child_edges.iter().any(|edge| edge.node == child))
                .map(|node| node.id)
                .collect::<Vec<_>>();
            for parent in parents {
                if affected.insert(parent) {
                    pending.push(parent);
                }
            }
        }
        for node in &affected {
            self.reconcile_type_operand(*node);
            if let Some(node) = self.nodes.get_mut(node.0 as usize) {
                node.invalidate_checked_descriptions();
                if declaration_identity_changed {
                    node.semantic_declaration_id = None;
                    node.semantic_type_syntax_range = None;
                    node.semantic_provider_declaration = None;
                    node.semantic_type_provider_anchors.clear();
                }
            }
            self.semantic_expression_ids.remove(node);
        }
        self.expression_node_ids
            .retain(|node| !affected.contains(node));
        self.root_type = None;
    }

    /// Discard checked descriptions affected by a captured batch of syntax edits.
    ///
    /// Ancestors are visited once even when several edited nodes share them.
    /// Lexical declaration anchors are removed only where naming syntax changed;
    /// an edit to a descendant does not rebind unchanged captured names.
    pub fn invalidate_captured_changes(
        &mut self,
        changed: &BTreeSet<CodeNodeId>,
        identity_changed: &BTreeSet<CodeNodeId>,
    ) {
        if changed.is_empty() {
            return;
        }
        let mut parents = vec![Vec::new(); self.nodes.len()];
        for node in &self.nodes {
            for edge in &node.child_edges {
                if let Some(parents) = parents.get_mut(edge.node.0 as usize) {
                    parents.push(node.id);
                }
            }
        }
        let mut affected = changed.clone();
        let mut pending = changed.iter().copied().collect::<Vec<_>>();
        while let Some(child) = pending.pop() {
            for parent in &parents[child.0 as usize] {
                if affected.insert(*parent) {
                    pending.push(*parent);
                }
            }
        }
        for id in &affected {
            self.reconcile_type_operand(*id);
            let node = &mut self.nodes[id.0 as usize];
            node.invalidate_checked_descriptions();
            if identity_changed.contains(id) {
                node.semantic_declaration_id = None;
                node.semantic_type_syntax_range = None;
                node.semantic_provider_declaration = None;
                node.semantic_type_provider_anchors.clear();
            }
            self.semantic_expression_ids.remove(id);
        }
        self.expression_node_ids
            .retain(|node| !affected.contains(node));
        self.root_type = None;
    }

    /// Drop retained type-form syntax when its editable operand no longer has
    /// that form. The public operand, not the old source description, wins.
    fn reconcile_type_operand(&mut self, id: CodeNodeId) {
        let Some(node) = self.nodes.get(id.0 as usize) else {
            return;
        };
        if !matches!(&node.metadata, crate::CodeNodeData::TypeInstantiation {
            poly: Some(_),
            ..
        }) {
            return;
        }
        let operand = node
            .child(crate::CodeChildRole::TypeValuedExpression)
            .and_then(|child| self.nodes.get(child.0 as usize));
        let is_identifier = operand.is_some_and(|operand| operand.kind == CodeNodeKind::Ident);
        let constraint_present = node.child(crate::CodeChildRole::TypeConstraint).is_some();
        let node = &mut self.nodes[id.0 as usize];
        let crate::CodeNodeData::TypeInstantiation { poly, .. } = &mut node.metadata else {
            return;
        };
        let mut changed = false;
        if poly.is_some() && !is_identifier {
            *poly = None;
            node.child_edges
                .retain(|edge| edge.role != crate::CodeChildRole::TypeConstraint);
            changed = true;
        } else if let Some(poly) = poly
            && !constraint_present
            && poly.constraint.take().is_some()
        {
            changed = true;
        }
        if changed {
            node.presentation = crate::CodePresentation::Synthesized;
        }
    }

    pub fn replace_node(
        &self,
        id: CodeNodeId,
        replacement: CodeNode,
    ) -> Result<Self, CodeTreeError> {
        let mut next = self.clone();
        next.replace(id, replacement)?;
        next.version = CodeTreeVersion(next.version.0.saturating_add(1));
        next.validate()?;
        Ok(next)
    }
}

fn same_modifiers(before: &[crate::CodeNodeChild], after: &[crate::CodeNodeChild]) -> bool {
    let key = |edge: &crate::CodeNodeChild| (edge.role, edge.modifier);
    if before.iter().map(key).eq(after.iter().map(key)) {
        return true;
    }
    let mut modifiers = BTreeMap::new();
    for edge in before {
        modifiers.entry(edge.role).or_insert(edge.modifier);
    }
    after
        .iter()
        .all(|edge| modifiers.get(&edge.role) == Some(&edge.modifier))
}
