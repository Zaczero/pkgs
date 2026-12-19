//! Canonical Compiler schema selection for syntax-node kinds.

use crate::{CodeChildRole, CodeNodeKind};

impl CodeNodeKind {
    /// The canonical schema kind, including public aliases sharing a record.
    /// Extension nodes have no canonical Compiler record.
    pub fn schema_kind(&self) -> Option<String> {
        Some(match self.jai_code_node_kind_tag().into_code_node_kind()? {
            Self::Directive(directive) => format!("Directive::{directive:?}"),
            kind => format!("{kind:?}"),
        })
    }

    /// Translate a public record's child field to the actual graph edge.
    /// Conditional directives share Code_If but retain distinct syntax roles.
    pub fn schema_child_role(&self, role: CodeChildRole) -> CodeChildRole {
        use CodeChildRole::*;
        if !matches!(
            self,
            Self::Directive(jai_parse::DirectiveKind::If | jai_parse::DirectiveKind::Ifx)
        ) {
            return role;
        }
        match role {
            IfCondition => DirectiveConditionalCondition,
            IfThenBlock => DirectiveConditionalBody,
            IfElseBlock => DirectiveConditionalElse,
            _ => role,
        }
    }

    /// Public subtype casts admit syntax aliases sharing a canonical record.
    /// Internal kinds without a public tag match only their own exact kind.
    pub fn can_cast_to(&self, expected: &Self) -> bool {
        self == expected
            || (expected.jai_code_node_kind_tag() != crate::JaiCodeNodeKindTag::Uninitialized
                && self.jai_code_node_kind_tag() == expected.jai_code_node_kind_tag())
    }
}
