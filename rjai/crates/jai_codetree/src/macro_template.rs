//! Binder identities and checked identifier roles in a structured macro body.

use crate::{CodeNodeId, CodeNodeKind, CodeTree, CodeTreeError};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct MacroBinderId(pub u32);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MacroBindingKind {
    Parameter,
    Local,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MacroBinder {
    pub id: MacroBinderId,
    pub text: String,
    pub kind: MacroBindingKind,
}

/// The role of an identifier in a structured macro template. There is
/// deliberately no unknown role: accepting an unclassified identifier here
/// would make a later name-based substitution fallback representable again.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MacroIdentifierRole {
    Binding {
        binder: MacroBinderId,
        kind: MacroBindingKind,
    },
    BoundReference {
        binder: MacroBinderId,
    },
    DefinitionReference,
    MemberSelector,
    CallerEscape,
    IteratorMetadata,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MacroIdentifier {
    pub node: CodeNodeId,
    pub text: String,
    pub role: MacroIdentifierRole,
}

/// Parsed macro body plus the complete, typed identity of every identifier in
/// it. Fields stay private so callers cannot construct a template containing
/// an identifier without a role.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MacroTemplate {
    tree: CodeTree,
    binders: Vec<MacroBinder>,
    identifiers: Vec<MacroIdentifier>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MacroIteratorSlot {
    Value,
    Index,
}

impl MacroTemplate {
    pub fn new(
        tree: CodeTree,
        mut binders: Vec<MacroBinder>,
        mut identifiers: Vec<MacroIdentifier>,
    ) -> Result<Self, CodeTreeError> {
        tree.validate()?;
        binders.sort_by_key(|binder| binder.id);
        let expected_binders = (0..binders.len())
            .map(|index| MacroBinderId(index as u32))
            .collect::<Vec<_>>();
        let recorded_binders = binders.iter().map(|binder| binder.id).collect::<Vec<_>>();
        if expected_binders != recorded_binders {
            return Err(CodeTreeError::InvalidMacroBinders {
                expected: expected_binders,
                recorded: recorded_binders,
            });
        }
        identifiers.sort_by_key(|identifier| identifier.node);
        let identifier_nodes = tree
            .nodes
            .iter()
            .filter(|node| node.kind == CodeNodeKind::Ident)
            .map(|node| node.id)
            .collect::<Vec<_>>();
        let recorded_nodes = identifiers
            .iter()
            .map(|identifier| identifier.node)
            .collect::<Vec<_>>();
        if identifier_nodes != recorded_nodes {
            return Err(CodeTreeError::IncompleteMacroIdentifierRoles {
                identifier_nodes,
                recorded_nodes,
            });
        }
        for identifier in &identifiers {
            let node = &tree.nodes[identifier.node.0 as usize];
            if node.text.as_deref() != Some(identifier.text.as_str()) {
                return Err(CodeTreeError::MacroIdentifierTextMismatch {
                    node: identifier.node,
                    expected: node.text.clone().unwrap_or_default(),
                    actual: identifier.text.clone(),
                });
            }
            if let MacroIdentifierRole::Binding { binder, .. }
            | MacroIdentifierRole::BoundReference { binder } = identifier.role
                && binders.get(binder.0 as usize).is_none()
            {
                return Err(CodeTreeError::InvalidMacroBinderReference {
                    node: identifier.node,
                    binder,
                });
            }
        }
        Ok(Self {
            tree,
            binders,
            identifiers,
        })
    }

    pub fn tree(&self) -> &CodeTree {
        &self.tree
    }

    pub fn binders(&self) -> &[MacroBinder] {
        &self.binders
    }

    pub fn identifiers(&self) -> &[MacroIdentifier] {
        &self.identifiers
    }

    pub fn identifier(&self, node: CodeNodeId) -> Option<&MacroIdentifier> {
        self.identifiers
            .binary_search_by_key(&node, |identifier| identifier.node)
            .ok()
            .map(|index| &self.identifiers[index])
    }
}
