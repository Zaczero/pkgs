//! Procedure header graphs for TYPECHECKED reflection: formal declarations,
//! return slots, and header notes.

use jai_base::{FileId, TextRange, UnitId};

use crate::builder::NodeBuilder;
use crate::{
    CodeChildRole, CodeClassification, CodeNode, CodeNodeId, CodeNodeKind, CodeSyntaxContextId,
    CodeTree,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProcedureHeaderDeclaration {
    pub name: Option<String>,
    pub semantic_declaration_id: Option<u32>,
}

/// Header data for a compiler-owned procedure that has no source syntax.
/// These headers expose declaration slots and semantic identities without
/// fabricating type syntax or source expression nodes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SyntheticProcedureHeader {
    pub name: String,
    pub range: TextRange,
    pub parameters: Vec<ProcedureHeaderDeclaration>,
    pub returns: Vec<ProcedureHeaderDeclaration>,
}

/// Build one source-owned container for the header graphs in a TYPECHECKED
/// message. Header roots are real procedure nodes; the block is only the
/// graph's ownership root and is never exposed as a procedure header.
pub fn procedure_header_graph(
    unit: impl Into<jai_base::SourceOwnerIdentity<UnitId>> + Copy,
    file: FileId,
    source: &[u8],
    source_name: Option<&[u8]>,
) -> CodeTree {
    let mut builder = NodeBuilder::new(source, unit, file, CodeSyntaxContextId(0));
    let root = builder.push(CodeNodeKind::Block, TextRange::new(0, source.len()), None);
    let mut tree = builder.finish(root, CodeClassification::Block, Vec::new());
    tree.source_name = source_name.map(ToOwned::to_owned);
    tree
}

/// Append a projected parser header without reinterpreting its coordinates in
/// the receiving graph. The original pin owns every copied syntax occurrence.
pub fn append_retained_procedure_header(
    tree: &mut CodeTree,
    header: &crate::PublishedCodeTree,
) -> Result<CodeNodeId, crate::CodeTreeError> {
    header.node_of_kind(header.root, CodeNodeKind::ProcedureHeader)?;
    let offset = tree.nodes.len();
    let remap = |id: CodeNodeId| {
        (id.0 as usize)
            .checked_add(offset)
            .and_then(|id| u32::try_from(id).ok())
            .map(CodeNodeId)
            .ok_or(crate::CodeTreeError::UnknownNode(id))
    };
    let mut nodes = Vec::with_capacity(header.nodes.len());
    for original in &header.nodes {
        let mut node = original.clone();
        node.source = header.syntax_source(original.id)?;
        if matches!(node.presentation, crate::CodePresentation::Parsed) {
            node.presentation =
                crate::CodePresentation::SourceSlots(header.presentation_slots(original.id)?);
        }
        node.id = remap(original.id)?;
        for child in &mut node.child_edges {
            child.node = remap(child.node)?;
        }
        // Non-owning links in both syntax and checked metadata remain local
        // to the copied occurrence when they originally named its graph.

        let reference = |reference| match reference {
            crate::CodeNodeReference::Local(id) => remap(id).map(crate::CodeNodeReference::Local),
            owned => Ok(owned),
        };
        node.metadata.remap_references(reference)?;
        node.enclosing_load = node.enclosing_load.map(reference).transpose()?;
        if let Some(call) = &mut node.procedure_call {
            call.resolved_procedure_expression = call
                .resolved_procedure_expression
                .map(reference)
                .transpose()?;
            for argument in &mut call.arguments_sorted {
                *argument = argument.map(reference).transpose()?;
            }
            call.macro_expansion_block = call.macro_expansion_block.map(reference).transpose()?;
        }
        nodes.push(node);
    }
    let root = remap(header.root)?;
    tree.nodes.extend(nodes);
    Ok(root)
}

pub fn append_synthetic_procedure_header_nodes(
    unit: impl Into<jai_base::SourceOwnerIdentity<UnitId>> + Copy,
    file: FileId,
    source: &[u8],
    syntax_context: CodeSyntaxContextId,
    header: &SyntheticProcedureHeader,
    nodes: &mut Vec<CodeNode>,
) -> CodeNodeId {
    let mut builder =
        NodeBuilder::extending(source, unit, file, syntax_context, std::mem::take(nodes));
    let root = builder.push(
        CodeNodeKind::ProcedureHeader,
        header.range,
        Some(header.name.clone()),
    );
    let argument_count = u32::try_from(header.parameters.len()).unwrap_or(u32::MAX);
    for (index, declaration) in header.parameters.iter().enumerate() {
        let node = synthetic_header_declaration(&mut builder, header.range, declaration);
        builder.add_child(root, CodeChildRole::ProcedureParameter(index as u32), node);
    }
    for (index, declaration) in header.returns.iter().enumerate() {
        let node = synthetic_header_declaration(&mut builder, header.range, declaration);
        builder.add_child(root, CodeChildRole::ProcedureReturn(index as u32), node);
    }
    builder.node_mut(root).procedure_argument_count = argument_count;
    builder.sort_child_edges_by_source_order(root);
    *nodes = builder.nodes;
    root
}

fn synthetic_header_declaration(
    builder: &mut NodeBuilder<'_>,
    range: TextRange,
    declaration: &ProcedureHeaderDeclaration,
) -> CodeNodeId {
    let node = builder.push(
        CodeNodeKind::Declaration,
        range,
        Some(declaration.name.clone().unwrap_or_default()),
    );
    builder.node_mut(node).semantic_declaration_id = declaration.semantic_declaration_id;
    node
}

#[cfg(test)]
mod tests;
