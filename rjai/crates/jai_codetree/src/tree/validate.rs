use super::*;
use crate::CodeTypeInstantiationFlags;
use crate::node::type_directive_modifier_mask;

impl CodeTree {
    pub fn validate(&self) -> Result<(), CodeTreeError> {
        if self.nodes.is_empty() {
            return Err(CodeTreeError::Empty);
        }
        if self.schema_version != CODE_SCHEMA_VERSION {
            return Err(CodeTreeError::SchemaMismatch {
                expected: CODE_SCHEMA_VERSION,
                actual: self.schema_version,
            });
        }
        if self.nodes.get(self.root.0 as usize).is_none() {
            return Err(CodeTreeError::UnknownNode(self.root));
        }
        let local_unit = self
            .nodes
            .iter()
            .find(|node| self.is_local_parsed_source(node.id))
            .and_then(|node| node.source.location())
            .map(|source| source.owner);
        for (index, node) in self.nodes.iter().enumerate() {
            let expected = CodeNodeId(index as u32);
            if node.id != expected {
                return Err(CodeTreeError::InvalidNodeId {
                    expected,
                    actual: node.id,
                });
            }
            let location = node.source.location();
            let backing = self.source_backing(node.id);
            if self.is_local_parsed_source(node.id)
                && let (Some(source), Some(local_unit)) = (location, local_unit)
                && source.owner != local_unit
            {
                return Err(CodeTreeError::SourceUnitMismatch {
                    node: node.id,
                    expected: local_unit,
                    actual: source.owner,
                });
            }
            if let Some(source) = location
                && (source.range.start > source.range.end
                    || backing.is_none_or(|backing| source.range.end as usize > backing.len()))
            {
                return Err(CodeTreeError::InvalidSourceRange {
                    node: node.id,
                    range: source.range,
                });
            }
            if !matches!(node.presentation, crate::CodePresentation::Synthesized)
                && location.is_none()
            {
                return Err(CodeTreeError::MissingPresentationSource(node.id));
            }
            if let crate::CodeNodeData::Declaration {
                binder_range: Some(range),
                ..
            }
            | crate::CodeNodeData::Ident {
                name_token: Some(range),
                ..
            } = node.metadata
                && (range.start >= range.end
                    || location.is_none_or(|source| {
                        range.start < source.range.start || range.end > source.range.end
                    }))
            {
                return Err(CodeTreeError::InvalidSourceRange {
                    node: node.id,
                    range,
                });
            }
            if let Some(binder) = node.metadata.aggregate_binder() {
                use crate::CodeAggregateBinder::{Declaration, Member};
                let (Member { name: range, .. } | Declaration(range)) = binder;
                if range.start >= range.end
                    || location.is_none_or(|source| match binder {
                        Member { value, .. } => {
                            range.start < source.range.start || range.end > value.start
                        },
                        Declaration(_) => range.end > source.range.start,
                    })
                {
                    return Err(CodeTreeError::InvalidSourceRange {
                        node: node.id,
                        range,
                    });
                }
            }
            if let Some(crate::CodeAggregateBinder::Member { value, .. }) =
                node.metadata.aggregate_binder()
                && (value.start >= value.end
                    || location.is_none_or(|source| value.end > source.range.end))
            {
                return Err(CodeTreeError::InvalidSourceRange {
                    node: node.id,
                    range: value,
                });
            }
            if let crate::CodePresentation::GroupedToken(token) = node.presentation
                && (!node.child_edges.is_empty()
                    || !matches!(node.kind, CodeNodeKind::Ident | CodeNodeKind::Literal)
                    || token.start >= token.end
                    || location.is_none_or(|source| {
                        source.range.start >= token.start || token.end >= source.range.end
                    }))
            {
                return Err(CodeTreeError::InvalidPresentationSlots(node.id));
            }
            if let crate::CodePresentation::SourceSlots(slots) = &node.presentation {
                let mut roles = BTreeSet::new();
                if slots.len() != node.child_edges.len()
                    || slots.iter().any(|slot| {
                        !roles.insert(slot.role)
                            || slot.range.start > slot.range.end
                            || location.is_none_or(|source| {
                                slot.range.start < source.range.start
                                    || slot.range.end > source.range.end
                            })
                            || backing.is_none_or(|backing| slot.range.end as usize > backing.len())
                    })
                    || !node.child_edges.iter().all(|edge| roles.remove(&edge.role))
                {
                    return Err(CodeTreeError::InvalidPresentationSlots(node.id));
                }
            }
            if node.kind == CodeNodeKind::Extract
                && !matches!(&node.metadata, crate::CodeNodeData::Extract {
                    index: Some(_)
                })
            {
                return Err(CodeTreeError::MissingExtractIndex(node.id));
            }
            // Graph admission applies the same modifier exclusion as
            // the source parser, including after ordinary-memory edits.
            if node.kind == CodeNodeKind::Directive(jai_parse::DirectiveKind::Run)
                && matches!(
                    &node.metadata,
                    crate::CodeNodeData::DirectiveRun(syntax)
                        if syntax.mode() == crate::CodeRunMode::HostStallable
                )
            {
                return Err(CodeTreeError::InvalidRunModifiers(node.id));
            }
            if let crate::CodeNodeData::TypeInstantiation {
                flags, modifiers, ..
            } = &node.metadata
            {
                let directive = flags.contains(CodeTypeInstantiationFlags::TYPE_DIRECTIVE);
                // A wrapper has one editable operand. Do not retain a second,
                // flattened view that can disagree with it after recapture.
                // Modifier spelling, not a bit in the stored flag mask, owns
                // the selection of `distinct` and `isa`.
                let target = node.child(crate::CodeChildRole::TypeDirectiveTarget);
                if flags.intersects(type_directive_modifier_mask())
                    || directive != target.is_some()
                    || (!directive && !modifiers.is_empty())
                    || target.is_some_and(|id| {
                        node.child_edges.len() != 1
                            || self
                                .nodes
                                .get(id.0 as usize)
                                .is_none_or(|n| n.kind != CodeNodeKind::TypeInstantiation)
                    })
                {
                    return Err(CodeTreeError::InvalidTypeDirective(node.id));
                }
            }
            if let crate::CodeNodeData::TypeInstantiation { poly, .. } = &node.metadata
                && (poly.as_ref().and_then(|poly| poly.constraint).is_some()
                    != node.child(crate::CodeChildRole::TypeConstraint).is_some()
                    || (poly.is_some()
                        && (node
                            .child(crate::CodeChildRole::TypeValuedExpression)
                            .and_then(|child| self.nodes.get(child.0 as usize))
                            .is_none_or(|child| child.kind != CodeNodeKind::Ident)
                            || node.child(crate::CodeChildRole::TypePointerTo).is_some()
                            || node
                                .child(crate::CodeChildRole::TypeArrayElementType)
                                .is_some())))
            {
                return Err(CodeTreeError::InvalidTypeConstraint(node.id));
            }
            let rendered_type_len = node.text.as_ref().map_or_else(
                || {
                    location.map_or(0, |source| {
                        source.range.end.saturating_sub(source.range.start) as usize
                    })
                },
                String::len,
            );
            for anchor in &node.semantic_type_provider_anchors {
                if !matches!(
                    &node.kind,
                    CodeNodeKind::Type | CodeNodeKind::Ident | CodeNodeKind::BinaryOperator
                ) || anchor.rendered_range.start > anchor.rendered_range.end
                    || anchor.rendered_range.end as usize > rendered_type_len
                    || location.is_none_or(|source| {
                        anchor.source.owner != source.owner || anchor.source.file != source.file
                    })
                    || anchor.source.range.start > anchor.source.range.end
                    || backing
                        .is_none_or(|backing| anchor.source.range.end as usize > backing.len())
                    || anchor.rendered_range.end - anchor.rendered_range.start
                        != anchor.source.range.end - anchor.source.range.start
                {
                    return Err(CodeTreeError::InvalidProviderDeclarationAnchor {
                        node: node.id,
                        range: anchor.rendered_range,
                    });
                }
            }
            match (
                matches!(
                    &node.kind,
                    CodeNodeKind::BinaryOperator
                        | CodeNodeKind::UnaryOperator
                        | CodeNodeKind::Subscript
                ),
                node.operator_type,
            ) {
                // Ordinary zero-initialized compound records omit
                // the operator; declaration properties supply the default.
                (false, _) if node.kind == CodeNodeKind::CompoundDeclaration => {
                    if let Some(value) = node.operator_type
                        && value != 0
                        && jai_parse::compiler_operator_type_spelling(value).is_none()
                    {
                        return Err(CodeTreeError::InvalidOperatorType {
                            node: node.id,
                            value,
                        });
                    }
                },
                (true, None) => {
                    return Err(CodeTreeError::MissingOperatorType(node.id));
                },
                (true, Some(value))
                    if jai_parse::compiler_operator_type_spelling(value).is_none() =>
                {
                    return Err(CodeTreeError::InvalidOperatorType {
                        node: node.id,
                        value,
                    });
                },
                (false, Some(_)) => {
                    return Err(CodeTreeError::OperatorTypeOnNonOperator(node.id));
                },
                _ => {},
            }
            let mut roles = BTreeSet::new();
            let mut block_member_indices = BTreeSet::new();
            let mut block_statement_indices = BTreeSet::new();
            let mut using_filter_indices = BTreeSet::new();
            let mut directive_insert_expression_indices = BTreeSet::new();
            let mut aggregate_element_indices = BTreeSet::new();
            let mut make_varargs_expression_indices = BTreeSet::new();
            let mut procedure_modify_indices = BTreeSet::new();
            let mut struct_modify_indices = BTreeSet::new();
            for edge in &node.child_edges {
                if !roles.insert(edge.role) {
                    return Err(CodeTreeError::DuplicateChildRole {
                        parent: node.id,
                        role: edge.role,
                    });
                }
                if self.nodes.get(edge.node.0 as usize).is_none() {
                    return Err(CodeTreeError::InvalidChild {
                        parent: node.id,
                        child: edge.node,
                    });
                }
                if !edge.role.valid_for(&node.kind) {
                    return Err(CodeTreeError::InvalidChildRole {
                        parent: node.id,
                        kind: node.kind.clone(),
                        role: edge.role,
                        location: location.cloned().map(Box::new),
                    });
                }
                if edge.modifier != crate::CodeArgumentModifier::None
                    && !(node.kind == CodeNodeKind::Aggregate
                        && matches!(edge.role, crate::CodeChildRole::AggregateElement(_)))
                {
                    return Err(CodeTreeError::InvalidArgumentModifier {
                        parent: node.id,
                        role: edge.role,
                    });
                }
                if node.kind == CodeNodeKind::Block {
                    match edge.role {
                        crate::CodeChildRole::BlockMember(index) => {
                            block_member_indices.insert(index);
                        },
                        crate::CodeChildRole::BlockStatement(index) => {
                            block_statement_indices.insert(index);
                        },
                        _ => {},
                    }
                }
                if let crate::CodeChildRole::UsingFilter(index) = edge.role {
                    using_filter_indices.insert(index);
                }
                if let crate::CodeChildRole::MakeVarargsExpression(index) = edge.role {
                    make_varargs_expression_indices.insert(index);
                }
                if let crate::CodeChildRole::DirectiveInsertExpression(index) = edge.role {
                    directive_insert_expression_indices.insert(index);
                }
                match edge.role {
                    crate::CodeChildRole::AggregateElement(index)
                        if node.kind == CodeNodeKind::Aggregate =>
                    {
                        aggregate_element_indices.insert(index);
                    },
                    crate::CodeChildRole::ProcedureHeaderModifyDirective(index)
                        if node.kind == CodeNodeKind::ProcedureHeader =>
                    {
                        procedure_modify_indices.insert(index);
                    },
                    crate::CodeChildRole::StructModifyDirective(index)
                        if node.kind == CodeNodeKind::Struct =>
                    {
                        struct_modify_indices.insert(index);
                    },
                    _ => {},
                }
                // SourceSlots already proved a bijection and checked every range.
                if matches!(node.presentation, crate::CodePresentation::Parsed) {
                    let range = self
                        .source_location(edge.node)
                        .ok_or(CodeTreeError::MissingPresentationSource(edge.node))?
                        .range;
                    let parent_range = location
                        .ok_or(CodeTreeError::MissingPresentationSource(node.id))?
                        .range;
                    if range.start > range.end
                        || range.start < parent_range.start
                        || range.end > parent_range.end
                        || backing.is_none_or(|backing| range.end as usize > backing.len())
                    {
                        return Err(CodeTreeError::InvalidChildRange {
                            parent: node.id,
                            child: edge.node,
                        });
                    }
                }
            }
            for (expected, actual) in block_member_indices.into_iter().enumerate() {
                if usize::try_from(actual).ok() != Some(expected) {
                    return Err(CodeTreeError::BlockChildIndexMismatch {
                        parent: node.id,
                        role: crate::CodeChildRole::BlockMember(actual),
                        expected: u32::try_from(expected).unwrap_or(u32::MAX),
                        actual,
                    });
                }
            }
            for (expected, actual) in block_statement_indices.into_iter().enumerate() {
                if usize::try_from(actual).ok() != Some(expected) {
                    return Err(CodeTreeError::BlockChildIndexMismatch {
                        parent: node.id,
                        role: crate::CodeChildRole::BlockStatement(actual),
                        expected: u32::try_from(expected).unwrap_or(u32::MAX),
                        actual,
                    });
                }
            }
            if node.kind == CodeNodeKind::Using {
                for (expected, actual) in using_filter_indices.into_iter().enumerate() {
                    if usize::try_from(actual).ok() != Some(expected) {
                        return Err(CodeTreeError::IndexedChildRoleMismatch {
                            parent: node.id,
                            expected: crate::CodeChildRole::UsingFilter(
                                u32::try_from(expected).unwrap_or(u32::MAX),
                            ),
                            actual: crate::CodeChildRole::UsingFilter(actual),
                        });
                    }
                }
            }
            if matches!(
                node.kind,
                CodeNodeKind::Directive(jai_parse::DirectiveKind::Insert)
            ) {
                for (expected, actual) in
                    directive_insert_expression_indices.into_iter().enumerate()
                {
                    if usize::try_from(actual).ok() != Some(expected) {
                        return Err(CodeTreeError::IndexedChildRoleMismatch {
                            parent: node.id,
                            expected: crate::CodeChildRole::DirectiveInsertExpression(
                                u32::try_from(expected).unwrap_or(u32::MAX),
                            ),
                            actual: crate::CodeChildRole::DirectiveInsertExpression(actual),
                        });
                    }
                }
            }
            for (expected, actual) in aggregate_element_indices.into_iter().enumerate() {
                if usize::try_from(actual).ok() != Some(expected) {
                    return Err(CodeTreeError::IndexedChildRoleMismatch {
                        parent: node.id,
                        expected: crate::CodeChildRole::AggregateElement(
                            u32::try_from(expected).unwrap_or(u32::MAX),
                        ),
                        actual: crate::CodeChildRole::AggregateElement(actual),
                    });
                }
            }
            for (expected, actual) in make_varargs_expression_indices.into_iter().enumerate() {
                if usize::try_from(actual).ok() != Some(expected) {
                    return Err(CodeTreeError::IndexedChildRoleMismatch {
                        parent: node.id,
                        expected: crate::CodeChildRole::MakeVarargsExpression(
                            u32::try_from(expected).unwrap_or(u32::MAX),
                        ),
                        actual: crate::CodeChildRole::MakeVarargsExpression(actual),
                    });
                }
            }
            for (expected, actual) in procedure_modify_indices.into_iter().enumerate() {
                if usize::try_from(actual).ok() != Some(expected) {
                    return Err(CodeTreeError::IndexedChildRoleMismatch {
                        parent: node.id,
                        expected: crate::CodeChildRole::ProcedureHeaderModifyDirective(
                            u32::try_from(expected).unwrap_or(u32::MAX),
                        ),
                        actual: crate::CodeChildRole::ProcedureHeaderModifyDirective(actual),
                    });
                }
            }
            for (expected, actual) in struct_modify_indices.into_iter().enumerate() {
                if usize::try_from(actual).ok() != Some(expected) {
                    return Err(CodeTreeError::IndexedChildRoleMismatch {
                        parent: node.id,
                        expected: crate::CodeChildRole::StructModifyDirective(
                            u32::try_from(expected).unwrap_or(u32::MAX),
                        ),
                        actual: crate::CodeChildRole::StructModifyDirective(actual),
                    });
                }
            }
            if matches!(
                &node.kind,
                CodeNodeKind::ProcedureCall | CodeNodeKind::Return
            ) {
                let _ = self.arguments(node.id)?;
            }
            if let Some(crate::CodeNodeReference::Local(reference)) = node.enclosing_load {
                self.node(reference)?;
            }
        }
        let mut walk = super::traversal::OwnedWalk::new(self);
        let mut reached = vec![false; self.nodes.len()];
        let mut pending = vec![self.root];
        while let Some(id) = pending.pop() {
            walk.walk(
                id,
                |node| {
                    if std::mem::replace(&mut reached[node.id.0 as usize], true) {
                        return Ok(false);
                    }
                    for reference in node.references() {
                        if let CodeNodeReference::Local(id) = reference {
                            pending.push(id);
                        }
                    }
                    Ok(true)
                },
                |_| {},
            )?;
        }
        if let Some(index) = reached.iter().position(|&seen| !seen) {
            return Err(CodeTreeError::UnreachableNode(CodeNodeId(index as u32)));
        }
        Ok(())
    }
}
