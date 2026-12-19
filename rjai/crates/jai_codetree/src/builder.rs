//! The node builder every lowering into Code writes through.

use std::collections::BTreeMap;

use jai_base::{FileId, TextRange, UnitId};

use crate::{
    CODE_SCHEMA_VERSION, CodeChildRole, CodeClassification, CodeNode, CodeNodeChild, CodeNodeFlags,
    CodeNodeId, CodeNodeKind, CodeSource, CodeSyntaxContextId, CodeTree, CodeTreeError,
    CodeTreeVersion,
};

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CodeProjectionError {
    #[error("The Code syntax is invalid: {error}")]
    InvalidTree {
        #[source]
        error: Box<CodeTreeError>,
        range: TextRange,
    },
    #[error("The {directive:?} directive contains unsupported child {ordinal} of kind {}.", .child_kind.jai_code_node_kind_name())]
    UnclassifiedDirectiveChild {
        directive: jai_parse::DirectiveKind,
        child_kind: CodeNodeKind,
        ordinal: usize,
        range: TextRange,
    },
    #[error(
        "The typed declaration without an initializer contains block syntax that belongs to neither its type nor its initializer."
    )]
    UnownedDeclarationBlock { range: TextRange },
}

impl CodeProjectionError {
    pub fn source_range(&self) -> TextRange {
        match self {
            Self::InvalidTree { range, .. }
            | Self::UnclassifiedDirectiveChild { range, .. }
            | Self::UnownedDeclarationBlock { range } => *range,
        }
    }

    pub(crate) fn invalid_tree(tree: &CodeTree, error: CodeTreeError) -> Self {
        Self::InvalidTree {
            range: validation_error_range(tree, tree.root, &error),
            error: Box::new(error),
        }
    }
}

/// Code nodes under construction, with the source and provenance they share.
pub(crate) struct NodeBuilder<'a> {
    pub(crate) source: &'a [u8],
    pub(crate) shared_source: Option<crate::CodeSourceText>,
    owner: jai_base::SourceOwnerIdentity<UnitId>,
    file: FileId,
    syntax_context: CodeSyntaxContextId,
    pub(crate) nodes: Vec<CodeNode>,
}

impl<'a> NodeBuilder<'a> {
    pub(crate) fn new(
        source: &'a [u8],
        owner: impl Into<jai_base::SourceOwnerIdentity<UnitId>>,
        file: FileId,
        syntax_context: CodeSyntaxContextId,
    ) -> Self {
        Self::extending(source, owner, file, syntax_context, Vec::new())
    }

    /// A builder that appends to the nodes of an existing graph.
    pub(crate) fn extending(
        source: &'a [u8],
        owner: impl Into<jai_base::SourceOwnerIdentity<UnitId>>,
        file: FileId,
        syntax_context: CodeSyntaxContextId,
        nodes: Vec<CodeNode>,
    ) -> Self {
        Self {
            source,
            shared_source: None,
            owner: owner.into(),
            file,
            syntax_context,
            nodes,
        }
    }

    /// Add a childless node of `kind` over `range`, spelled `text`.
    pub(crate) fn push(
        &mut self,
        kind: CodeNodeKind,
        range: TextRange,
        text: Option<String>,
    ) -> CodeNodeId {
        let id = CodeNodeId(self.nodes.len() as u32);
        let semantic_type_syntax_range = matches!(&kind, CodeNodeKind::Type).then_some(range);
        let mut metadata = crate::CodeNodeData::for_kind(&kind);
        if let crate::CodeNodeData::Ident { flags, name_token } = &mut metadata
            && let Some(spelling) = text.as_deref()
        {
            if spelling.starts_with('`') {
                flags.insert(crate::CodeIdentFlags::HAS_SCOPE_MODIFIER);
            }
            if spelling.contains('\\') {
                *name_token = Some(range);
            }
        }
        self.nodes.push(CodeNode {
            id,
            kind,
            flags: CodeNodeFlags::default(),
            source: crate::CodeSyntaxSource::Authored {
                location: CodeSource {
                    owner: self.owner,
                    file: self.file,
                    range,
                    origin: None,
                },
                context: self.syntax_context,
            },
            lookup_scope: None,
            presentation: crate::CodePresentation::Parsed,
            text,
            literal: None,
            child_edges: Vec::new(),
            enclosing_load: None,
            operator_type: None,
            type_info_id: None,
            semantic_declaration_id: None,
            semantic_type_syntax_range,
            semantic_provider_declaration: None,
            semantic_type_provider_anchors: Vec::new(),
            metadata,
            procedure_call: None,
            procedure_flags: crate::CodeProcedureFlags::default(),
            procedure_argument_count: 0,
        });
        id
    }

    /// Compiler exposes both effective iterator names even when neither
    /// binder was written. Implicit names occupy an empty span at `for`.
    /// Return the optional declaration and effective identifier for each slot.
    pub(crate) fn for_identifiers(
        &mut self,
        node: CodeNodeId,
        start: u32,
        value: Option<(String, TextRange)>,
        index: Option<(String, TextRange)>,
    ) -> [(Option<CodeNodeId>, CodeNodeId); 2] {
        let empty = TextRange { start, end: start };
        let [value_decl, index_decl] = [
            (&value, CodeChildRole::ForValueDeclaration),
            (&index, CodeChildRole::ForIndexDeclaration),
        ]
        .map(|(binding, role)| {
            let (name, range) = binding.as_ref()?;
            let declaration = self.push(CodeNodeKind::Declaration, *range, Some(name.clone()));
            self.node_mut(declaration).metadata = crate::CodeNodeData::Declaration {
                flags: crate::CodeDeclarationFlags::IS_ITERATOR,
                formal: None,
                binder_range: Some(*range),
            };
            self.add_child(node, role, declaration);
            Some(declaration)
        });
        [
            (value_decl, value, "it", CodeChildRole::ForValueIdentifier),
            (
                index_decl,
                index,
                "it_index",
                CodeChildRole::ForIndexIdentifier,
            ),
        ]
        .map(|(declaration, binding, default, role)| {
            let (name, range) = binding.unwrap_or_else(|| (default.into(), empty));
            let ident = self.push(CodeNodeKind::Ident, range, Some(name));
            self.add_child(node, role, ident);
            (declaration, ident)
        })
    }

    /// Case markers and statements arrive as flat siblings. A public Case owns
    /// everything through the gap before the next marker; the final arm ends
    /// at its last statement. Only the marker has a syntax occurrence.
    pub(crate) fn finish_cases(&mut self, block: CodeNodeId) {
        use CodeChildRole::{BlockMember, BlockStatement, CaseThenBlock};
        use CodeNodeKind::{Block, Case, Directive};
        let is_case = |edge: &CodeNodeChild| self.nodes[edge.node.0 as usize].kind == Case;
        if !self.nodes[block.0 as usize]
            .child_edges
            .iter()
            .any(|edge| matches!(edge.role, BlockStatement(_)) && is_case(edge))
        {
            return;
        }
        let mut edges = std::mem::take(&mut self.node_mut(block).child_edges);
        let statements: Vec<_> = edges
            .extract_if(.., |edge| matches!(edge.role, BlockStatement(_)))
            .collect();
        debug_assert!(edges.iter().all(|edge| matches!(edge.role, BlockMember(_))));
        self.node_mut(block).child_edges = edges;
        let mut statements = statements.as_slice();
        let mut index = 0;
        while let Some((head, tail)) = statements.split_first() {
            let case = head.node;
            self.add_child(block, BlockStatement(index), case);
            index += 1;
            if self.nodes[case.0 as usize].kind != Case {
                statements = tail;
                continue;
            }
            let count = tail
                .iter()
                .position(|edge| self.nodes[edge.node.0 as usize].kind == Case)
                .unwrap_or(tail.len());
            let (arm, rest) = tail.split_at(count);
            let range = |id: CodeNodeId| self.nodes[id.0 as usize].source.parser_location().range;
            let start = range(case).end;
            let end = rest.first().map_or_else(
                || arm.last().map_or(start, |edge| range(edge.node).end),
                |edge| range(edge.node).start,
            );
            let body = self.push(Block, TextRange { start, end }, None);
            let mut marked_as_fallthrough = false;
            for (i, statement) in arm.iter().enumerate() {
                marked_as_fallthrough |= self.nodes[statement.node.0 as usize].kind
                    == Directive(jai_parse::DirectiveKind::Through);
                self.add_child(body, BlockStatement(i as u32), statement.node);
            }
            self.add_child(case, CaseThenBlock, body);
            let marker = self.node_mut(case);
            marker.metadata = crate::CodeNodeData::Case {
                marked_as_fallthrough,
            };
            marker.source.parser_location_mut().range.end = end;
            statements = rest;
        }
    }

    /// All written types share one type-valued list, not the first target's type.
    pub(crate) fn type_list(&mut self, span: TextRange) -> (CodeNodeId, CodeNodeId) {
        let root = self.push(CodeNodeKind::TypeInstantiation, span, None);
        let list = self.push(CodeNodeKind::Aggregate, span, None);
        self.add_child(root, CodeChildRole::TypeValuedExpression, list);
        (root, list)
    }

    /// Turn the projected declaration into the public target list and shared
    /// properties record. Only real target nodes carry binder provenance.
    pub(crate) fn finish_compound(
        &mut self,
        id: CodeNodeId,
        targets: Vec<CodeNodeChild>,
        operator: Option<u32>,
        per_target_annotations: bool,
    ) {
        let span = |edge: &CodeNodeChild| {
            self.nodes[edge.node.0 as usize]
                .source
                .parser_location()
                .range
        };
        let target_range = TextRange {
            start: span(targets.first().expect("compound targets")).start,
            end: span(targets.last().expect("compound targets")).end,
        };
        let list = self.push(CodeNodeKind::Aggregate, target_range, None);
        self.node_mut(list).child_edges = targets;

        let mut property_edges = Vec::new();
        let mut suffix_edges = Vec::new();
        for edge in std::mem::take(&mut self.node_mut(id).child_edges) {
            if matches!(
                edge.role,
                CodeChildRole::DeclarationAlignment | CodeChildRole::DeclarationNote(_)
            ) {
                suffix_edges.push(edge);
            } else if !(per_target_annotations && edge.role == CodeChildRole::DeclarationType) {
                property_edges.push(edge);
            }
        }
        let property_start = target_range.end;
        let property_end = property_edges
            .iter()
            .map(|edge| {
                self.nodes[edge.node.0 as usize]
                    .source
                    .parser_location()
                    .range
                    .end
            })
            .max()
            .unwrap_or(property_start);
        let properties = self.push(
            CodeNodeKind::Declaration,
            TextRange::new(property_start as usize, property_end as usize),
            Some(String::new()),
        );
        self.node_mut(properties).metadata = std::mem::take(&mut self.node_mut(id).metadata);
        self.node_mut(properties).child_edges = property_edges;

        let parent = self.node_mut(id);
        parent.kind = CodeNodeKind::CompoundDeclaration;
        parent.operator_type = operator;
        parent.child_edges.push(CodeNodeChild {
            role: CodeChildRole::CompoundAssignment,
            node: list,
            modifier: Default::default(),
        });
        parent.child_edges.push(CodeNodeChild {
            role: CodeChildRole::CompoundProperties,
            node: properties,
            modifier: Default::default(),
        });
        parent.child_edges.extend(suffix_edges);
        // Notes/alignment keep their own actual occurrence slots, independent of
        // the common property's source interval.
        let ranges = self.nodes[id.0 as usize]
            .child_edges
            .iter()
            .map(|edge| crate::CodePresentationSlot {
                role: edge.role,
                range: self.nodes[edge.node.0 as usize]
                    .source
                    .parser_location()
                    .range,
            })
            .collect();
        self.node_mut(id).presentation = crate::CodePresentation::SourceSlots(ranges);
    }

    /// Add a childless node of `kind` spelled as the source it covers.
    pub(crate) fn push_spelled(&mut self, kind: CodeNodeKind, range: TextRange) -> CodeNodeId {
        let text = self
            .source
            .get(range.start as usize..range.end as usize)
            .and_then(|bytes| std::str::from_utf8(bytes).ok())
            .map(str::to_owned);
        self.push(kind, range, text)
    }

    /// A grouped leaf is edited by token, but retains the full occurrence
    /// for locations and replay of the surrounding parentheses and trivia.
    pub(crate) fn push_expression_spelling(
        &mut self,
        kind: CodeNodeKind,
        range: TextRange,
        spelling: TextRange,
    ) -> CodeNodeId {
        let id = self.push_spelled(kind, spelling);
        if spelling != range {
            let leaf = self.node_mut(id);
            leaf.source.parser_location_mut().range = range;
            leaf.presentation = crate::CodePresentation::GroupedToken(spelling);
        }
        id
    }

    pub(crate) fn push_type_ident(&mut self, range: TextRange) -> CodeNodeId {
        let node = self.push_spelled(CodeNodeKind::Ident, range);
        self.node_mut(node).semantic_type_syntax_range = Some(range);
        node
    }

    pub(crate) fn push_type_call(&mut self, range: TextRange) -> CodeNodeId {
        let call = self.push(CodeNodeKind::ProcedureCall, range, None);
        self.node_mut(call).semantic_type_syntax_range = Some(range);
        call
    }

    /// The public graph presents a qualified type as an ordinary dot operator.
    pub(crate) fn push_type_selector(
        &mut self,
        range: TextRange,
        selector: CodeNodeId,
    ) -> CodeNodeId {
        let node = self.push(CodeNodeKind::BinaryOperator, range, None);
        let data = self.node_mut(node);
        data.operator_type = Some(u32::from(b'.'));
        data.semantic_type_syntax_range = Some(range);
        self.add_child(node, CodeChildRole::BinaryRight, selector);
        node
    }

    pub(crate) fn push_procedure_body(
        &mut self,
        header: CodeNodeId,
        range: TextRange,
    ) -> CodeNodeId {
        let body = self.push(CodeNodeKind::ProcedureBody, range, None);
        self.node_mut(body).metadata = crate::CodeNodeData::ProcedureBody {
            header: Some(crate::CodeNodeReference::Local(header)),
        };
        body
    }

    /// An expression after `=>` occupies the same public block and return
    /// roles as a written return, without inventing delimiters in its source.
    pub(crate) fn attach_procedure_content(&mut self, body: CodeNodeId, content: CodeNodeId) {
        let node = &self.nodes[content.0 as usize];
        let block = if node.kind == CodeNodeKind::Block {
            content
        } else {
            let range = node.source.parser_location().range;
            let block = self.push(CodeNodeKind::Block, range, None);
            let returned = self.push(CodeNodeKind::Return, range, None);
            // The wrappers have no source delimiters. If an edit makes them
            // explicit, synthesize the braces and keyword around the operand.
            self.node_mut(block).presentation = crate::CodePresentation::Synthesized;
            self.node_mut(returned).presentation = crate::CodePresentation::Synthesized;
            self.node_mut(returned).metadata = crate::CodeNodeData::Return {
                flags: crate::CodeReturnFlags::AUTO_INSERTED_FOR_QUICK_LAMBDA,
            };
            self.add_child(
                returned,
                CodeChildRole::ReturnArgumentExpression(0),
                content,
            );
            self.add_child(block, CodeChildRole::BlockStatement(0), returned);
            block
        };
        self.add_child(body, CodeChildRole::ProcedureBodyBlock, block);
    }

    pub(crate) fn file(&self) -> FileId {
        self.file
    }

    pub(crate) fn node_mut(&mut self, id: CodeNodeId) -> &mut CodeNode {
        &mut self.nodes[id.0 as usize]
    }

    pub(crate) fn add_child(&mut self, parent: CodeNodeId, role: CodeChildRole, child: CodeNodeId) {
        self.node_mut(parent).child_edges.push(CodeNodeChild {
            modifier: Default::default(),
            role,
            node: child,
        });
    }

    pub(crate) fn sort_child_edges_by_source_order(&mut self, parent: CodeNodeId) {
        let mut edges = std::mem::take(&mut self.nodes[parent.0 as usize].child_edges);
        edges.sort_by_key(|edge| {
            let range = self.nodes[edge.node.0 as usize]
                .source
                .parser_location()
                .range;
            (range.start, range.end, edge.role.order_key())
        });
        self.nodes[parent.0 as usize].child_edges = edges;
    }

    pub(crate) fn try_finish(
        self,
        root: CodeNodeId,
        classification: CodeClassification,
        expression_node_ids: Vec<CodeNodeId>,
    ) -> Result<CodeTree, CodeProjectionError> {
        let tree = self.finish(root, classification, expression_node_ids);
        tree.validate()
            .map_err(|error| CodeProjectionError::invalid_tree(&tree, error))?;
        Ok(tree)
    }

    pub(crate) fn finish(
        mut self,
        root: CodeNodeId,
        classification: CodeClassification,
        expression_node_ids: Vec<CodeNodeId>,
    ) -> CodeTree {
        for index in 0..self.nodes.len() {
            self.sort_child_edges_by_source_order(CodeNodeId(index as u32));
        }
        CodeTree {
            root,
            nodes: self.nodes,
            source: self
                .shared_source
                .unwrap_or_else(|| std::sync::Arc::<[u8]>::from(self.source).into()),
            presentation_buffer: None,
            source_name: None,
            capture_scope: None,
            capture_origin: None,
            semantic_expression_ids: BTreeMap::new(),
            semantic_hir_owner: None,
            descriptor_capture: None,
            capture_bindings: Default::default(),
            expression_node_ids,
            flat_occurrences: Default::default(),
            classification,
            root_type: None,
            schema_version: CODE_SCHEMA_VERSION,
            version: CodeTreeVersion(0),
        }
    }
}

fn validation_error_range(tree: &CodeTree, root: CodeNodeId, error: &CodeTreeError) -> TextRange {
    let id = match error {
        CodeTreeError::InvalidArgumentsNode(node)
        | CodeTreeError::InvalidArgumentRoles(node)
        | CodeTreeError::UnreachableNode(node)
        | CodeTreeError::UnknownNode(node)
        | CodeTreeError::InvalidLiteral(node)
        | CodeTreeError::InvalidQueryKind(node)
        | CodeTreeError::MissingOperatorType(node)
        | CodeTreeError::NotLoopControl(node)
        | CodeTreeError::OperatorTypeOnNonOperator(node)
        | CodeTreeError::InvalidRunModifiers(node)
        | CodeTreeError::InvalidTypeDirective(node)
        | CodeTreeError::InvalidTypeConstraint(node)
        | CodeTreeError::MissingOperatorToken(node)
        | CodeTreeError::Cycle(node)
        | CodeTreeError::MacroIdentifierTextMismatch { node, .. }
        | CodeTreeError::InvalidMacroBinderReference { node, .. } => Some(*node),
        CodeTreeError::InvalidNodeId { expected, .. } => Some(*expected),
        CodeTreeError::InvalidChild { parent, .. }
        | CodeTreeError::DuplicateChildRole { parent, .. }
        | CodeTreeError::IndexedChildRoleMismatch { parent, .. }
        | CodeTreeError::BlockChildIndexMismatch { parent, .. }
        | CodeTreeError::InvalidChildRange { parent, .. } => Some(*parent),
        CodeTreeError::SourceUnitMismatch { node, .. } => Some(*node),
        CodeTreeError::InvalidChildRole {
            parent,
            location: source,
            ..
        } => {
            if let Some(source) = source {
                return source.range;
            }
            Some(*parent)
        },
        CodeTreeError::WrongNodeKind { node, .. }
        | CodeTreeError::InvalidOperatorType { node, .. } => Some(*node),
        CodeTreeError::InvalidSourceRange { range, .. } => return *range,
        CodeTreeError::IncompleteMacroIdentifierRoles {
            identifier_nodes, ..
        } => identifier_nodes.first().copied(),
        _ => None,
    };
    id.and_then(|id| tree.nodes.get(id.0 as usize))
        .or_else(|| tree.nodes.get(root.0 as usize))
        .map_or(TextRange::new(0, 0), |node| {
            node.source.parser_location().range
        })
}

#[cfg(test)]
#[path = "builder/tests.rs"]
mod tests;
