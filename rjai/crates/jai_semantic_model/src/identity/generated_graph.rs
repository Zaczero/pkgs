//! Structural occurrences in the immutable graph selected by a generation.
//!
//! Local graph keys authenticate retained pins; portable output follows the
//! actual graph and incoming syntax roles instead of serializing those keys.

use std::sync::Arc;

use jai_codetree::{CodeChildRole, CodeGraphImage, CodeNode, CodeNodeId, PublishedCodeTree};

use crate::CodeReferenceKey;

/// The source operation a statement occurrence represents.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum StatementOperationRole {
    /// The occurrence's own statement.
    Node,
    /// A nested run sharing the conditional's occurrence.
    ConditionalRun,
}

/// The operation a selected graph occurrence supplies.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum GraphOperationRole {
    /// An expression, including one whose enclosing statement shares its node.
    Expression,
    /// A statement operation selected from the node.
    Statement(StatementOperationRole),
}

/// The selected graph and the actual generation that owns it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GraphOperationSource {
    /// Source-issued generation and its retained inputs.
    pub generation: Arc<crate::GeneratedDeclarationOwner>,
    /// Selected graph root and incoming syntax roles.
    pub occurrence: GeneratedGraphOccurrence,
}

/// Graph input and role associated with an operation by source admission.
///
/// Constructing this description does not issue an operation; the HIR source
/// owner establishes that association during its transactional admission.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GraphOperationSelection {
    /// Original graph and generator.
    pub source: GraphOperationSource,
    /// Operation role at the selected occurrence.
    pub role: GraphOperationRole,
}

/// A source-issued operation together with its selected graph interpretation.
///
/// The pair is descriptive until the retained HIR source authenticates that
/// the operation was issued for this exact graph occurrence and role.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GraphOperationOrigin {
    /// Operation issued by the original source owner.
    pub operation: crate::GenerationOperationIdentity,
    /// Graph and role associated with that operation by source admission.
    pub selection: GraphOperationSelection,
}

/// One selected graph root and its ordered incoming child roles.
///
/// Different incoming occurrences of an aliased node remain distinct. Cloning
/// this capability retains the exact same immutable graph selection.
#[derive(Clone)]
pub struct GeneratedGraphOccurrence {
    graph: Arc<CodeGraphImage>,
    root: CodeReferenceKey,
    path: Arc<[CodeChildRole]>,
    selected_pin: PublishedCodeTree,
    selected_node: CodeNodeId,
}

/// The selected graph does not contain this structural occurrence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GeneratedGraphOccurrenceError {
    DifferentGraph,
    /// A Code value must select its published revision's root.
    InvalidCodeRoot(CodeNodeId),
    MissingNode(CodeNodeId),
    MissingRole(CodeChildRole),
    RepeatedRole(CodeChildRole),
}

impl GeneratedGraphOccurrence {
    /// Authenticate the root and every incoming role in one retained graph.
    pub fn select(
        graph: Arc<CodeGraphImage>,
        root: CodeReferenceKey,
        path: impl Into<Arc<[CodeChildRole]>>,
    ) -> Result<Self, GeneratedGraphOccurrenceError> {
        let path = path.into();
        let (pin, node) = resolve(&graph, &root, &path)?;
        let selected_pin = pin.clone();
        let selected_node = node.id;
        Ok(Self {
            graph,
            root,
            path,
            selected_pin,
            selected_node,
        })
    }

    pub fn graph(&self) -> &Arc<CodeGraphImage> {
        &self.graph
    }

    pub fn root(&self) -> &CodeReferenceKey {
        &self.root
    }

    pub fn path(&self) -> &[CodeChildRole] {
        &self.path
    }

    /// Follow one uniquely selected child role in this retained occurrence.
    ///
    /// Distinct incoming roles remain distinct occurrences even when their
    /// child nodes are shared. Non-owning references are not child roles.
    ///
    /// # Errors
    ///
    /// Returns the missing or repeated role, or an invalid selected child.
    pub fn child(&self, role: CodeChildRole) -> Result<Self, GeneratedGraphOccurrenceError> {
        let (_, node) = self.node();
        let mut matching = node.child_edges.iter().filter(|edge| edge.role == role);
        let child = matching
            .next()
            .ok_or(GeneratedGraphOccurrenceError::MissingRole(role))?;
        if matching.next().is_some() {
            return Err(GeneratedGraphOccurrenceError::RepeatedRole(role));
        }
        self.selected_pin
            .node(child.node)
            .map_err(|_| GeneratedGraphOccurrenceError::MissingNode(child.node))?;
        let mut path = self.path.to_vec();
        path.push(role);
        Ok(Self {
            graph: Arc::clone(&self.graph),
            root: self.root.clone(),
            path: path.into(),
            selected_pin: self.selected_pin.clone(),
            selected_node: child.node,
        })
    }

    /// The node admitted by `select`, in its same immutable retained pin.
    pub fn node(&self) -> (&PublishedCodeTree, &CodeNode) {
        (
            &self.selected_pin,
            &self.selected_pin.nodes[self.selected_node.0 as usize],
        )
    }
}

fn resolve<'a>(
    graph: &'a CodeGraphImage,
    root: &CodeReferenceKey,
    path: &[CodeChildRole],
) -> Result<(&'a PublishedCodeTree, &'a CodeNode), GeneratedGraphOccurrenceError> {
    let pin = graph
        .revision(root.graph.primary())
        .filter(|pin| {
            graph
                .revision_identity_for(pin.owner(), pin.version())
                .as_ref()
                == Some(&root.graph)
        })
        .ok_or(GeneratedGraphOccurrenceError::DifferentGraph)?;
    if root.kind == crate::CodeReferenceKind::Code && root.node != pin.root {
        return Err(GeneratedGraphOccurrenceError::InvalidCodeRoot(root.node));
    }
    let mut node = root.node;
    for &role in path {
        let current = pin
            .node(node)
            .map_err(|_| GeneratedGraphOccurrenceError::MissingNode(node))?;
        let mut matching = current.child_edges.iter().filter(|edge| edge.role == role);
        let edge = matching
            .next()
            .ok_or(GeneratedGraphOccurrenceError::MissingRole(role))?;
        if matching.next().is_some() {
            return Err(GeneratedGraphOccurrenceError::RepeatedRole(role));
        }
        node = edge.node;
    }
    let selected = pin
        .node(node)
        .map_err(|_| GeneratedGraphOccurrenceError::MissingNode(node))?;
    Ok((pin, selected))
}

impl std::fmt::Debug for GeneratedGraphOccurrence {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("GeneratedGraphOccurrence")
            .field("root", &self.root)
            .field("path", &self.path)
            .finish_non_exhaustive()
    }
}

impl PartialEq for GeneratedGraphOccurrence {
    fn eq(&self, other: &Self) -> bool {
        self.root == other.root && self.path == other.path
    }
}
impl Eq for GeneratedGraphOccurrence {}
impl PartialOrd for GeneratedGraphOccurrence {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for GeneratedGraphOccurrence {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (&self.root, &self.path).cmp(&(&other.root, &other.path))
    }
}
impl std::hash::Hash for GeneratedGraphOccurrence {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::hash::Hash::hash(&self.root, state);
        std::hash::Hash::hash(&self.path, state);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn child_occurrences_preserve_shared_syntax_and_exact_root_kind() {
        let mut root = CodeNode::unbound(CodeNodeId(0), jai_codetree::CodeNodeKind::Aggregate);
        let child = CodeNode::unbound(CodeNodeId(1), jai_codetree::CodeNodeKind::Ident);
        root.child_edges = [0, 1]
            .into_iter()
            .map(|index| jai_codetree::CodeNodeChild {
                role: CodeChildRole::AggregateElement(index),
                node: child.id,
                modifier: Default::default(),
            })
            .collect();
        let tree = jai_codetree::CodeTree::from_syntax(root.id, vec![root, child]).unwrap();
        let pin = jai_codetree::CodeTreeStore::new().publish(tree).unwrap();
        let graph = Arc::new(CodeGraphImage::close(pin.clone(), |_, _| None).unwrap());
        let key = CodeReferenceKey {
            graph: graph.revision_identity(),
            node: pin.root,
            kind: crate::CodeReferenceKind::Code,
        };
        let occurrence =
            GeneratedGraphOccurrence::select(Arc::clone(&graph), key.clone(), Vec::new()).unwrap();
        let first = occurrence
            .child(CodeChildRole::AggregateElement(0))
            .unwrap();
        let second = occurrence
            .child(CodeChildRole::AggregateElement(1))
            .unwrap();
        assert_eq!(first.node().1.id, second.node().1.id);
        assert_ne!(first, second, "incoming occurrence roles remain distinct");
        assert_eq!(
            first,
            GeneratedGraphOccurrence::select(Arc::clone(&graph), key.clone(), vec![
                CodeChildRole::AggregateElement(0)
            ],)
            .unwrap()
        );
        let invalid = CodeReferenceKey {
            node: CodeNodeId(1),
            ..key
        };
        assert!(matches!(
            GeneratedGraphOccurrence::select(graph, invalid, Vec::new()),
            Err(GeneratedGraphOccurrenceError::InvalidCodeRoot(CodeNodeId(
                1
            )))
        ));
    }
}
