use std::borrow::Cow;

use super::*;
use crate::{
    CodeChildRole as Role, CodeProcedureFlags, CodeReturnFlags, CodeTypeInstantiationFlags,
};

#[derive(Clone, Copy)]
pub(super) struct SourceChild {
    node: CodeNodeId,
    role: Role,
    range: TextRange,
}

/// Incoming grammar roles can use a record without introducing its optional
/// name, while other occurrences of the same syntax node keep that name.
#[derive(Clone, Copy)]
pub(super) enum RenderingRole {
    Syntax,
    CompoundProperties(Option<SourceChild>),
    ProcedureFormal,
    /// The formal's source gap already contains `..`.
    SpreadElement,
    StructArguments,
    TypeOperand,
}

impl RenderAnchors<'_> {
    fn check_bytes(&self, end: usize) -> Result<(), CodeTreeError> {
        if end > self.byte_limit {
            return Err(CodeTreeError::RenderLimit {
                variable: RENDER_BYTES.variable,
            });
        }
        Ok(())
    }
}

impl RenderingRole {
    pub(super) fn for_child(role: Role) -> Self {
        match role {
            Role::TypeValuedExpression | Role::EnumBackingType => Self::TypeOperand,
            Role::StructArgumentsBlock => Self::StructArguments,
            Role::ProcedureParameter(_) | Role::ProcedureReturn(_) => Self::ProcedureFormal,
            _ => Self::Syntax,
        }
    }
}

impl CodeNode {
    pub(super) fn is_varargs_type(&self) -> bool {
        matches!(self.metadata, crate::CodeNodeData::TypeInstantiation { flags, .. }
            if flags.contains(CodeTypeInstantiationFlags::VARARGS))
    }
}

impl CodeTree {
    // Elide only the wrapper owned by a quick lambda. A grafted return
    // in an ordinary procedure or a block with other statements must still
    // return, even if its donor was an expression-bodied arrow.
    pub(super) fn procedure_body_spelling(
        &self,
        header: &CodeNode,
        body: CodeNodeId,
    ) -> Result<CodeNodeId, CodeTreeError> {
        if header.procedure_flags.contains(CodeProcedureFlags::QUICK)
            && let Some(block) = self.node(body)?.child(Role::ProcedureBodyBlock)
            && let [statement] = self.node(block)?.child_edges.as_slice()
            && statement.role == Role::BlockStatement(0)
            && let returned = self.node(statement.node)?
            && let crate::CodeNodeData::Return { flags } = returned.metadata
            && flags.contains(CodeReturnFlags::AUTO_INSERTED_FOR_QUICK_LAMBDA)
            && let [value] = returned.child_edges.as_slice()
            && value.role == Role::ReturnArgumentExpression(0)
        {
            return Ok(value.node);
        }
        Ok(body)
    }

    /// A node's spelling: the text an edit gave it, else the source it covers.
    pub fn node_text(&self, id: CodeNodeId) -> Result<String, CodeTreeError> {
        let node = self.node(id)?;
        if let Some(text) = &node.text {
            return Ok(text.clone());
        }
        if let Some(source) = node.source.location() {
            return Ok(self.source_text_for(id, source.range));
        }
        self.render_node(id)
    }

    /// Render a node while preserving source gaps and recursively reflecting
    /// replacements made to nested nodes.
    pub fn render_node(&self, id: CodeNodeId) -> Result<String, CodeTreeError> {
        Ok(String::from_utf8_lossy_owned(self.render_bytes(id)?))
    }

    /// Replay the actual Jai source bytes, including non-UTF-8 literals and
    /// comments. Compiler edits and the guest string ABI use this operation.
    pub fn render_bytes(&self, id: CodeNodeId) -> Result<Vec<u8>, CodeTreeError> {
        self.render_node_inner::<false>(id, &mut RenderAnchors::default())
    }

    pub(super) fn render_node_inner<const UTF8: bool>(
        &self,
        id: CodeNodeId,
        anchors: &mut RenderAnchors<'_>,
    ) -> Result<Vec<u8>, CodeTreeError> {
        jai_base::try_run_on_compiler_stack(|| {
            self.render_occurrence_inner::<UTF8>(id, anchors, 0, RenderingRole::Syntax)
        })
        .map_err(|_| CodeTreeError::CompilerStack)?
    }

    pub(super) fn render_occurrence_inner<const UTF8: bool>(
        &self,
        id: CodeNodeId,
        anchors: &mut RenderAnchors<'_>,
        output_offset: usize,
        role: RenderingRole,
    ) -> Result<Vec<u8>, CodeTreeError> {
        // A shared subtree may be reached by a longer path than during capture.
        if jai_base::stack_exhausted() {
            return Err(CodeTreeError::CompilerStack);
        }
        anchors.remaining_occurrences =
            anchors
                .remaining_occurrences
                .checked_sub(1)
                .ok_or(CodeTreeError::RenderLimit {
                    variable: RENDER_OCCURRENCES.variable,
                })?;
        let node = self.node(id)?;
        let (rendered, spelling) = if let crate::CodePresentation::GroupedToken(token) =
            node.presentation
        {
            let outer = self
                .source_location(id)
                .ok_or(CodeTreeError::MissingPresentationSource(id))?
                .range;
            let spelling_len = node
                .text
                .as_ref()
                .map_or_else(|| token.len(), |text| text.len());
            anchors.check_bytes(
                output_offset + outer.len().saturating_sub(token.len()) + spelling_len,
            )?;
            let mut bytes = self
                .source_render_bytes::<UTF8>(id, TextRange {
                    start: outer.start,
                    end: token.start,
                })
                .into_owned();
            let start = bytes.len();
            if let Some(text) = &node.text {
                bytes.extend_from_slice(text.as_bytes());
            } else {
                bytes.extend_from_slice(&self.source_render_bytes::<UTF8>(id, token));
            }
            let spelling = start..bytes.len();
            bytes.extend_from_slice(&self.source_render_bytes::<UTF8>(id, TextRange {
                start: token.end,
                end: outer.end,
            }));
            (bytes, spelling)
        } else {
            let rendered = if matches!(node.presentation, crate::CodePresentation::Synthesized) {
                self.render_synthesized_node::<UTF8>(id, anchors, output_offset, role)?
            } else {
                self.render_source_node::<UTF8>(id, anchors, output_offset, role)?
            };
            let spelling = 0..rendered.len();
            (rendered, spelling)
        };
        // The child's offset includes the complete prefix in every ancestor.
        anchors.check_bytes(output_offset + rendered.len())?;
        let range = TextRange::new(output_offset + spelling.start, output_offset + spelling.end);
        if node.kind == CodeNodeKind::Ident
            && let Some(roles) = anchors.roles.as_mut()
            && jai_parse::inlining_modifier(&rendered[spelling]).is_some()
        {
            // A synthetic identifier can lack a lexical donor. Its role is
            // still fixed even if the graft changed the surrounding grammar.
            roles.push(jai_parse::GeneratedRole::Identifier(range));
        }
        if let Some(anchors) = anchors.origins.as_mut() {
            match node.kind {
                CodeNodeKind::ProcedureCall
                // An import used as a value (M :: #import ...) occupies
                // an opaque expression slot, not a directive statement.
                | CodeNodeKind::Extension { .. }
                | CodeNodeKind::Directive(
                    jai_parse::DirectiveKind::Import
                        | jai_parse::DirectiveKind::Load
                        | jai_parse::DirectiveKind::Insert
                        | jai_parse::DirectiveKind::RunAndInsert
                ) => anchors.source_sites.push((range,id)),
                CodeNodeKind::Ident => {
                    // A fresh identifier still needs an occurrence: insertion-site
                    // lookup must survive even when its body lowers later.
                    anchors.names.push(CodeRenderedName {range, node:id});
                    if let Some(declaration) = node.semantic_provider_declaration
                        && let Some(source) = node.source.location()
                    {
                        anchors.providers.push(CodeRenderedProviderDeclaration {
                            range,
                            kind: crate::CodeProviderDeclarationKind::Value,
                            node: id,
                            source: source.clone(),
                            declaration,
                        });
                    }
                },
                _ => {},
            }
            for anchor in &node.semantic_type_provider_anchors {
                let start = output_offset + anchor.rendered_range.start as usize;
                let end = output_offset + anchor.rendered_range.end as usize;
                if anchor.rendered_range.start > anchor.rendered_range.end
                    || end > output_offset + rendered.len()
                {
                    return Err(CodeTreeError::InvalidProviderDeclarationAnchor {
                        node: id,
                        range: anchor.rendered_range,
                    });
                }
                anchors.providers.push(CodeRenderedProviderDeclaration {
                    range: TextRange::new(start, end),
                    kind: crate::CodeProviderDeclarationKind::Type,
                    node: id,
                    source: anchor.source.clone(),
                    declaration: anchor.declaration,
                });
            }
        }
        Ok(rendered)
    }

    fn render_source_node<const UTF8: bool>(
        &self,
        id: CodeNodeId,
        anchors: &mut RenderAnchors<'_>,
        output_offset: usize,
        role: RenderingRole,
    ) -> Result<Vec<u8>, CodeTreeError> {
        let node = &self.nodes[id.0 as usize];
        let source_range = self
            .source_location(id)
            .ok_or(CodeTreeError::MissingPresentationSource(id))?
            .range;
        let member_value = match (role, node.metadata.aggregate_binder()) {
            (
                RenderingRole::TypeOperand,
                Some(crate::CodeAggregateBinder::Member { value, .. }),
            ) => Some(value),
            _ => None,
        };
        let source_range = member_value.unwrap_or(source_range);
        let binder = self.declaration_binder(id)?;
        let name_override =
            if member_value.is_some() || matches!(role, RenderingRole::CompoundProperties(_)) {
                None
            } else if let crate::CodeNodeData::Ident {
                name_token: Some(token),
                ..
            } = node.metadata
                && token.start > source_range.start
                && let Some(text) = node.text.as_deref()
            {
                // An array binder exposes `$name`, but the intervening trivia
                // belongs to the source even when the name changes.
                let source = self.source_render_bytes::<false>(id, source_range);
                let sigil = if source.starts_with(b"$$") { "$$" } else { "$" };
                text.strip_prefix(sigil)
                    .filter(|_| source.as_ref() != text.as_bytes())
                    .map(|name| (Some(token), name.to_owned()))
            } else if let Some((range, source_name)) = binder {
                node.text
                    .as_deref()
                    .filter(|name| name.as_bytes() != source_name)
                    .map(|name| (Some(range), name.to_owned()))
            } else if let Some(name) = node.text.as_deref() {
                match node.metadata.aggregate_binder() {
                    Some(crate::CodeAggregateBinder::Member { name: range, .. }) => {
                        let spelling = self
                            .source_backing(id)
                            .and_then(|bytes| bytes.get(range.start as usize..range.end as usize))
                            .ok_or(CodeTreeError::InvalidSourceRange { node: id, range })?;
                        let authored = jai_parse::identifier_continuation_text(spelling)
                            .ok_or(CodeTreeError::InvalidNamedNode(id))?;
                        (authored != name).then(|| (Some(range), name.to_owned()))
                    },
                    Some(crate::CodeAggregateBinder::Declaration(_)) => None,
                    None if node.kind == CodeNodeKind::ProcedureHeader => {
                        match self.source_procedure_name(id)? {
                            Some((range, original)) => {
                                (original != name).then(|| (Some(range), name.to_owned()))
                            },
                            None => Some((None, name.to_owned())),
                        }
                    },
                    None if matches!(node.kind, CodeNodeKind::Struct | CodeNodeKind::Enum) => {
                        Some((None, name.to_owned()))
                    },
                    None => None,
                }
            } else {
                None
            };
        let mut rendered = Vec::new();
        if node.is_varargs_type() && !matches!(role, RenderingRole::SpreadElement) {
            rendered.extend_from_slice(b"..");
        }
        // A parameterless header's text is its name, not its signature.
        if node.child_edges.is_empty() && node.kind != CodeNodeKind::ProcedureHeader {
            if let Some((range, name)) = name_override {
                rendered =
                    self.source_text_range_with_name::<UTF8>(id, source_range, range, &name)?;
            } else if let Some(text) = node
                .text
                .as_deref()
                .filter(|_| binder.is_none() && member_value.is_none())
            {
                anchors.check_bytes(output_offset + rendered.len() + text.len())?;
                rendered.extend_from_slice(text.as_bytes());
            } else {
                anchors.check_bytes(output_offset + rendered.len() + source_range.len())?;
                rendered.extend_from_slice(&self.source_render_bytes::<UTF8>(id, source_range));
            }
        } else {
            let operator = matches!(
                &node.kind,
                CodeNodeKind::BinaryOperator | CodeNodeKind::UnaryOperator
            ) || (node.kind == CodeNodeKind::Subscript
                && node.operator_type != Some(jai_parse::COMPILER_OPERATOR_TYPE_ARRAY_SUBSCRIPT));
            let mut children = self.source_children(node, source_range, role, operator)?;
            // `a,b: int #align 8 = 7,9` exposes alignment on the compound,
            // but its occurrence is inside the common properties interval.
            // Render it there, without inventing a second public edge.
            let mut alignment = None;
            if node.kind == CodeNodeKind::CompoundDeclaration
                && let Some(properties) = children
                    .iter()
                    .find(|c| c.role == Role::CompoundProperties)
                    .copied()
                && let Some(index) = children.iter().position(|c| {
                    c.role == Role::DeclarationAlignment
                        && c.range.start >= properties.range.start
                        && c.range.end <= properties.range.end
                })
            {
                // Replacing the complete record loses those source slots.
                // Never splice the original offset into another backing.
                if self.presentation_backing_key(id)
                    != self.presentation_backing_key(properties.node)
                    || self.source_location(properties.node).map(|s| s.range)
                        != Some(properties.range)
                    || matches!(
                        self.node(properties.node)?.presentation,
                        crate::CodePresentation::Synthesized
                    )
                {
                    return self.render_synthesized_node::<UTF8>(id, anchors, output_offset, role);
                }
                alignment = Some(children.remove(index));
            }
            if children.is_empty() {
                if let Some((range, name)) = name_override {
                    rendered =
                        self.source_text_range_with_name::<UTF8>(id, source_range, range, &name)?;
                } else {
                    anchors.check_bytes(output_offset + rendered.len() + source_range.len())?;
                    rendered.extend_from_slice(&self.source_render_bytes::<UTF8>(id, source_range));
                }
            } else {
                let mut gaps = if operator {
                    self.render_child_gaps::<UTF8>(id)?
                } else {
                    self.render_source_child_gaps::<UTF8>(id, source_range, &children)?
                };
                if !operator && let Some((range, name)) = name_override {
                    let mut index = 0;
                    let mut start = source_range.start;
                    while let Some(child) = children.get(index) {
                        if range.is_none_or(|range| range.end <= child.range.start) {
                            break;
                        }
                        start = child.range.end;
                        index += 1;
                    }
                    let gap = TextRange {
                        start,
                        end: children
                            .get(index)
                            .map_or(source_range.end, |child| child.range.start),
                    };
                    gaps[index] = self
                        .source_text_range_with_name::<UTF8>(id, gap, range, &name)?
                        .into();
                }
                if operator {
                    let value = node
                        .operator_type
                        .ok_or(CodeTreeError::MissingOperatorType(id))?;
                    let spelling = jai_parse::compiler_operator_type_spelling(value)
                        .ok_or(CodeTreeError::InvalidOperatorType { node: id, value })?;
                    let gap_ranges = self.render_child_gap_ranges(id)?;
                    if node.kind == CodeNodeKind::Subscript {
                        if value != jai_parse::COMPILER_OPERATOR_TYPE_ARRAY_SUBSCRIPT {
                            gaps[0] = Cow::Borrowed(&[]);
                            gaps[1] = format!(" {spelling} ").into_bytes().into();
                            gaps[2] = Cow::Borrowed(&[]);
                        } else {
                            let spans = self.operator_token_spans(id, node)?;
                            let mut by_gap = BTreeMap::<usize, Vec<(usize, usize)>>::new();
                            for (gap, start, end) in spans {
                                by_gap.entry(gap).or_default().push((start, end));
                            }
                            let open = by_gap.remove(&1).unwrap_or_default();
                            let close = by_gap.remove(&2).unwrap_or_default();
                            if open.len() != 1 || close.len() != 1 {
                                return Err(CodeTreeError::MissingOperatorToken(id));
                            }
                            gaps[1] = self.replace_operator_tokens::<UTF8>(
                                id,
                                gap_ranges[1],
                                open,
                                &format!(" {spelling} "),
                            );
                            gaps[2] =
                                self.replace_operator_tokens::<UTF8>(id, gap_ranges[2], close, "");
                        }
                    } else {
                        let spans = self.operator_token_spans(id, node)?;
                        let mut by_gap = BTreeMap::<usize, Vec<(usize, usize)>>::new();
                        for (gap, start, end) in spans {
                            by_gap.entry(gap).or_default().push((start, end));
                        }
                        for (gap, spans) in by_gap {
                            gaps[gap] = self.replace_operator_tokens::<UTF8>(
                                id,
                                gap_ranges[gap],
                                spans,
                                &spelling,
                            );
                        }
                    }
                }
                let spread = if matches!(&node.metadata, crate::CodeNodeData::Declaration {
                    formal: Some(crate::CodeFormalSyntax {
                        spread: Some(_),
                        ..
                    }),
                    ..
                }) {
                    children
                        .iter()
                        .position(|edge| edge.role == Role::DeclarationType)
                } else {
                    None
                };
                if let Some(index) = spread
                    && !self.node(children[index].node)?.is_varargs_type()
                {
                    // Remove only the marker, never `..` in a comment or
                    // a using filter. A rename may have shifted its offset.
                    let gap = gaps[index].to_mut();
                    let lexed = jai_parse::lex(jai_base::FileId(0), gap);
                    let tokens = lexed.tokens();
                    let marker = tokens
                        .ids()
                        .rfind(|&token| tokens.kind(token) == jai_parse::TokenKind::DotDot)
                        .ok_or(CodeTreeError::MissingOperatorToken(id))?;
                    let range = tokens.span(marker);
                    gap.drain(range.start as usize..range.end as usize);
                }
                // Count suffixes while descending: otherwise each active ancestor
                // could hold another full budget of pending source spelling.
                let mut pending_bytes = gaps.iter().map(|gap| gap.len()).sum::<usize>();
                // Gaps belong to the parent, including grouping collapsed
                // by Code projection. Only a group that owns an opener can
                // keep a modifier after replacing its first child. Leave
                // comments and the exact token boundaries to the lexer.
                if let Some(roles) = anchors.roles.as_mut()
                    && matches!(
                        node.kind,
                        CodeNodeKind::ProcedureCall
                            | CodeNodeKind::BinaryOperator
                            | CodeNodeKind::UnaryOperator
                            | CodeNodeKind::Subscript
                            | CodeNodeKind::Cast
                    )
                    && gaps[0].contains(&b'(')
                    && gaps[0].contains(&b'i')
                {
                    roles.push(jai_parse::GeneratedRole::PostfixPrefix(TextRange::new(
                        output_offset,
                        output_offset + gaps[0].len(),
                    )));
                }
                for (index, edge) in children.into_iter().enumerate() {
                    pending_bytes -= gaps[index].len();
                    let role = if Some(index) == spread {
                        RenderingRole::SpreadElement
                    } else if edge.role == Role::CompoundProperties {
                        RenderingRole::CompoundProperties(alignment)
                    } else {
                        RenderingRole::for_child(edge.role)
                    };
                    let child_offset = output_offset + rendered.len() + gaps[index].len();
                    anchors.check_bytes(child_offset + pending_bytes)?;
                    let gap = std::mem::take(&mut gaps[index]);
                    rendered.extend_from_slice(&gap);
                    drop(gap);
                    let child = if edge.role == Role::ProcedureHeaderBody {
                        self.procedure_body_spelling(node, edge.node)?
                    } else {
                        edge.node
                    };
                    anchors.byte_limit -= pending_bytes;
                    let bytes =
                        self.render_occurrence_inner::<UTF8>(child, anchors, child_offset, role)?;
                    anchors.byte_limit += pending_bytes;
                    rendered.extend_from_slice(&bytes);
                }
                rendered.extend_from_slice(gaps.last().expect("child gaps include a suffix"));
            }
        }
        Ok(rendered)
    }

    fn source_children(
        &self,
        node: &CodeNode,
        parent: TextRange,
        role: RenderingRole,
        operator: bool,
    ) -> Result<Vec<SourceChild>, CodeTreeError> {
        let mut children = Vec::with_capacity(node.child_edges.len());
        let operand_binder = match role {
            RenderingRole::TypeOperand => node.metadata.aggregate_binder(),
            _ => None,
        };
        for (edge, range) in self.children_with_ranges(node) {
            let child = edge.node;
            if child.0 as usize >= self.nodes.len() {
                return Err(CodeTreeError::InvalidChild {
                    parent: node.id,
                    child,
                });
            }
            if operand_binder.is_some_and(|binder| binder.declaration_note(edge.role)) {
                continue;
            }
            let range = range?;
            if range.start < parent.start || range.end > parent.end {
                return Err(CodeTreeError::InvalidChildRange {
                    parent: node.id,
                    child,
                });
            }
            if operator || range.start != range.end {
                children.push(SourceChild {
                    node: child,
                    role: edge.role,
                    range,
                });
            }
        }
        if let RenderingRole::CompoundProperties(Some(alignment)) = role {
            children.push(alignment);
        }
        if !operator {
            // A Code_For may reference one range as both identifier and
            // declaration. Prefer the declaration when rendering it once.
            children
                .sort_by_key(|child| (child.range.start, child.range.end, child.role.order_key()));
            children.dedup_by_key(|child| child.range);
        }
        Ok(children)
    }

    fn render_source_child_gaps<const UTF8: bool>(
        &self,
        id: CodeNodeId,
        parent: TextRange,
        children: &[SourceChild],
    ) -> Result<Vec<Cow<'_, [u8]>>, CodeTreeError> {
        let mut gaps = Vec::with_capacity(children.len() + 1);
        let mut cursor = parent.start;
        for child in children {
            if child.range.start < cursor || child.range.end > parent.end {
                return Err(CodeTreeError::InvalidChildRange {
                    parent: id,
                    child: child.node,
                });
            }
            gaps.push(self.source_render_bytes::<UTF8>(id, TextRange {
                start: cursor,
                end: child.range.start,
            }));
            cursor = child.range.end;
        }
        gaps.push(self.source_render_bytes::<UTF8>(id, TextRange {
            start: cursor,
            end: parent.end,
        }));
        Ok(gaps)
    }

    pub(super) fn render_child_gaps<const UTF8: bool>(
        &self,
        id: CodeNodeId,
    ) -> Result<Vec<Cow<'_, [u8]>>, CodeTreeError> {
        Ok(self
            .render_child_gap_ranges(id)?
            .into_iter()
            .map(|(start, end)| self.source_render_bytes::<UTF8>(id, TextRange::new(start, end)))
            .collect())
    }

    pub(super) fn render_child_gap_ranges(
        &self,
        id: CodeNodeId,
    ) -> Result<Vec<(usize, usize)>, CodeTreeError> {
        let node = self
            .nodes
            .get(id.0 as usize)
            .ok_or(CodeTreeError::UnknownNode(id))?;
        let ranges = self.render_child_ranges(id)?;
        let mut gaps = Vec::with_capacity(ranges.len() + 1);
        let source_range = self
            .source_location(id)
            .ok_or(CodeTreeError::MissingPresentationSource(id))?
            .range;
        let mut cursor = source_range.start as usize;
        for (index, range) in ranges.into_iter().enumerate() {
            let start = range.start as usize;
            let end = range.end as usize;
            if start < cursor || end > source_range.end as usize {
                return Err(CodeTreeError::InvalidChildRange {
                    parent: id,
                    child: node.child_edges[index].node,
                });
            }
            gaps.push((cursor, start));
            cursor = end;
        }
        gaps.push((cursor, source_range.end as usize));
        Ok(gaps)
    }

    pub(super) fn operator_token_spans(
        &self,
        id: CodeNodeId,
        node: &CodeNode,
    ) -> Result<Vec<(usize, usize, usize)>, CodeTreeError> {
        let gaps = self.render_child_gap_ranges(id)?;
        let candidate_gaps = match &node.kind {
            // `.VALUE` is a binary dot with a single selector. The operator
            // is in its leading gap instead of between two operands.
            CodeNodeKind::BinaryOperator
                if gaps.len() == 2 && node.child(crate::CodeChildRole::BinaryLeft).is_some() =>
            {
                0..1
            },
            CodeNodeKind::BinaryOperator => 1..gaps.len().saturating_sub(1),
            CodeNodeKind::Subscript => 1..gaps.len().saturating_sub(1),
            CodeNodeKind::UnaryOperator => 0..gaps.len(),
            _ => return Err(CodeTreeError::OperatorTypeOnNonOperator(id)),
        };
        let mut spans = Vec::new();
        for gap in candidate_gaps {
            let (start, end) = gaps[gap];
            let source = self
                .source_backing(id)
                .ok_or(CodeTreeError::MissingPresentationSource(id))?
                .get(start..end)
                .ok_or(CodeTreeError::InvalidSourceRange {
                    node: id,
                    range: self
                        .source_location(id)
                        .ok_or(CodeTreeError::MissingPresentationSource(id))?
                        .range,
                })?;
            let lexed = jai_parse::lex(jai_base::FileId(0), source);
            for id in lexed.tokens().ids() {
                let kind = lexed.tokens().kind(id);
                let operator_token = match node.kind {
                    CodeNodeKind::Subscript => matches!(
                        kind,
                        jai_parse::TokenKind::LBracket | jai_parse::TokenKind::RBracket
                    ),
                    _ => {
                        matches!(
                            kind,
                            jai_parse::TokenKind::Comma | jai_parse::TokenKind::Dot
                        ) || jai_parse::operator_token(lexed.text(id)).is_some()
                    },
                };
                if operator_token {
                    let range = lexed.tokens().span(id);
                    spans.push((gap, range.start as usize, range.end as usize));
                }
            }
        }
        if spans.is_empty() {
            return Err(CodeTreeError::MissingOperatorToken(id));
        }
        Ok(spans)
    }

    pub(super) fn replace_operator_tokens<const UTF8: bool>(
        &self,
        id: CodeNodeId,
        gap: (usize, usize),
        spans: Vec<(usize, usize)>,
        spelling: &str,
    ) -> Cow<'_, [u8]> {
        let source = &self
            .source_backing(id)
            .expect("validated presentation backing")[gap.0..gap.1];
        let mut output = Vec::new();
        let mut cursor = 0;
        for (index, (start, end)) in spans.into_iter().enumerate() {
            output.extend_from_slice(&render_bytes_for::<UTF8>(&source[cursor..start]));
            if index == 0 {
                output.extend_from_slice(spelling.as_bytes());
            }
            cursor = end;
        }
        output.extend_from_slice(&render_bytes_for::<UTF8>(&source[cursor..]));
        Cow::Owned(output)
    }
}

/// Text callers request UTF-8 before offsets are recorded, not after. Byte
/// callers borrow every source gap without validating or transcoding it.
pub(super) fn render_bytes_for<const UTF8: bool>(bytes: &[u8]) -> std::borrow::Cow<'_, [u8]> {
    if UTF8 && let Cow::Owned(text) = String::from_utf8_lossy(bytes) {
        return Cow::Owned(text.into_bytes());
    }
    Cow::Borrowed(bytes)
}
