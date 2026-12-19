mod cells;
mod editor;
mod node_members;
mod runtime;
#[cfg(test)]
mod tests;

pub use cells::{CodeCells, CodeValueCaptureError, PinnedCodeValue};
pub use editor::CodeTreeEditor;
pub use runtime::CodeTreeRuntime;

use crate::{OwnedCode, OwnedCodeNode, Value};

/// File, start line/column, and end line/column (all coordinates one-based).
pub type CodeSourceSpan = (jai_base::FileId, i64, i64, i64, i64);

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CodeTreeRuntimeError {
    CompilerStack,
    RenderLimit {
        variable: &'static str,
    },
    InvalidValue,
    BorrowUnavailable {
        owner: jai_semantic_model::MetadataOwnerId,
    },
    StaleHandle(jai_codetree::CodeTreeVersion),
    ForeignOwner {
        expected: jai_semantic_model::MetadataOwnerId,
        actual: jai_semantic_model::MetadataOwnerId,
    },
    ForeignHandle {
        expected: jai_codetree::CodeTreeVersion,
        actual: jai_codetree::CodeTreeVersion,
    },
    InvalidNode(jai_codetree::CodeNodeId),
    InvalidLiteral(jai_codetree::CodeNodeId),
    /// A note node contains a malformed spelling.
    InvalidNote {
        node: jai_codetree::CodeNodeId,
        cause: jai_parse::StringLiteralError,
    },
    WrongNodeKind {
        node: jai_codetree::CodeNodeId,
        expected: jai_codetree::CodeNodeKind,
        actual: jai_codetree::CodeNodeKind,
    },
    InvalidOperatorType {
        value: u32,
    },
}

/// Describe both node kinds in the public Compiler enum's vocabulary.
pub(crate) fn kind_mismatch(
    expected: &jai_codetree::CodeNodeKind,
    actual: &jai_codetree::CodeNodeKind,
) -> impl std::fmt::Display {
    let expected = expected.jai_code_node_kind_name();
    let actual = actual.jai_code_node_kind_name();
    std::fmt::from_fn(move |f| {
        write!(
            f,
            "expected Code_Node_Kind.{expected}, received Code_Node_Kind.{actual}"
        )
    })
}

impl std::fmt::Display for CodeTreeRuntimeError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CompilerStack => jai_codetree::CodeTreeError::CompilerStack.fmt(formatter),
            Self::RenderLimit { variable } => {
                jai_codetree::CodeTreeError::RenderLimit { variable }.fmt(formatter)
            },
            Self::InvalidValue => formatter.write_str("the value is not a Compiler Code value"),
            Self::BorrowUnavailable { .. } => {
                formatter.write_str("the owning Compiler Code tree is currently unavailable")
            },
            Self::StaleHandle(_) => {
                formatter.write_str("the Code value belongs to an expired Code revision")
            },
            Self::ForeignOwner { .. } => {
                formatter.write_str("the Code value belongs to a different source owner")
            },
            Self::ForeignHandle { .. } => {
                formatter.write_str("the Code node belongs to a different Code revision")
            },
            Self::InvalidNode(_) => {
                formatter.write_str("the Code node does not exist in its owning Code tree")
            },
            Self::InvalidLiteral(_) => {
                formatter.write_str("the Code node is not a literal of the required form")
            },
            Self::InvalidNote { cause, .. } => {
                write!(
                    formatter,
                    "invalid Code note at byte {}: {cause}",
                    cause.offset
                )
            },
            Self::WrongNodeKind {
                expected, actual, ..
            } => write!(formatter, "{}", kind_mismatch(expected, actual)),
            Self::InvalidOperatorType { value } => {
                write!(formatter, "{value} is not a valid Operator_Type value")
            },
        }
    }
}

pub(crate) fn authenticated_code_store(
    store: &jai_codetree::CodeTreeStore,
    owner: jai_semantic_model::MetadataOwnerId,
) -> Result<&jai_codetree::CodeTreeStore, CodeTreeRuntimeError> {
    let actual = jai_semantic_model::MetadataOwnerId::from(store.owner());
    if actual != owner {
        return Err(CodeTreeRuntimeError::ForeignOwner {
            expected: owner,
            actual,
        });
    }
    Ok(store)
}

/// A `Code` value (a whole tree) or a `*Code_Node` inside one tree version,
/// with the metadata owner whose store holds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum CodeValue {
    Code(OwnedCode),
    Node(OwnedCodeNode),
}

impl From<CodeValue> for Value {
    fn from(value: CodeValue) -> Self {
        match value {
            CodeValue::Code(code) => Value::Code(code),
            CodeValue::Node(node) => Value::CodeNode(node),
        }
    }
}

impl TryFrom<&Value> for CodeValue {
    type Error = CodeTreeRuntimeError;

    fn try_from(value: &Value) -> Result<Self, Self::Error> {
        match value {
            Value::Code(code) => Ok(CodeValue::Code(*code)),
            Value::CodeNode(node) => Ok(CodeValue::Node(*node)),
            _ => Err(CodeTreeRuntimeError::InvalidValue),
        }
    }
}

impl CodeValue {
    /// The node this value designates: a tree's root, or the node itself.
    pub fn node(self) -> jai_codetree::CodeNodeHandle {
        match self {
            CodeValue::Node(node) => node.handle,
            CodeValue::Code(code) => jai_codetree::CodeNodeHandle {
                version: code.handle.version,
                node: code.handle.root,
            },
        }
    }

    pub fn owner(self) -> jai_semantic_model::MetadataOwnerId {
        match self {
            CodeValue::Code(code) => code.owner,
            CodeValue::Node(node) => node.owner,
        }
    }
}

pub(crate) fn map_code_tree_error(error: jai_codetree::CodeTreeError) -> CodeTreeRuntimeError {
    match error {
        jai_codetree::CodeTreeError::StaleHandle(version) => {
            CodeTreeRuntimeError::StaleHandle(version)
        },
        jai_codetree::CodeTreeError::ForeignHandle { expected, actual } => {
            CodeTreeRuntimeError::ForeignHandle { expected, actual }
        },
        jai_codetree::CodeTreeError::JournalIssuerMismatch { expected, actual } => {
            CodeTreeRuntimeError::ForeignOwner {
                expected: expected.into(),
                actual: actual.into(),
            }
        },
        jai_codetree::CodeTreeError::UnknownNode(node)
        | jai_codetree::CodeTreeError::RootMismatch { actual: node, .. }
        | jai_codetree::CodeTreeError::InvalidArgumentsNode(node)
        | jai_codetree::CodeTreeError::NotLoopControl(node)
        | jai_codetree::CodeTreeError::InvalidArgumentModifier { parent: node, .. }
        | jai_codetree::CodeTreeError::InvalidArgumentRoles(node) => {
            CodeTreeRuntimeError::InvalidNode(node)
        },
        jai_codetree::CodeTreeError::MissingPresentationSource(node)
        | jai_codetree::CodeTreeError::InvalidPresentationSlots(node) => {
            CodeTreeRuntimeError::InvalidNode(node)
        },
        jai_codetree::CodeTreeError::InvalidLiteral(node) => {
            CodeTreeRuntimeError::InvalidLiteral(node)
        },
        jai_codetree::CodeTreeError::WrongNodeKind {
            node,
            expected,
            actual,
        } => CodeTreeRuntimeError::WrongNodeKind {
            node,
            expected,
            actual,
        },
        jai_codetree::CodeTreeError::InvalidOperatorType { value, .. } => {
            CodeTreeRuntimeError::InvalidOperatorType { value }
        },
        jai_codetree::CodeTreeError::CompilerStack => CodeTreeRuntimeError::CompilerStack,
        jai_codetree::CodeTreeError::RenderLimit { variable } => {
            CodeTreeRuntimeError::RenderLimit { variable }
        },
        jai_codetree::CodeTreeError::Empty
        | jai_codetree::CodeTreeError::InvalidNodeId { .. }
        | jai_codetree::CodeTreeError::InvalidChild { .. }
        | jai_codetree::CodeTreeError::DuplicateChildRole { .. }
        | jai_codetree::CodeTreeError::IndexedChildRoleMismatch { .. }
        | jai_codetree::CodeTreeError::BlockChildIndexMismatch { .. }
        | jai_codetree::CodeTreeError::InvalidChildRole { .. }
        | jai_codetree::CodeTreeError::InvalidChildRange { .. }
        | jai_codetree::CodeTreeError::InvalidSourceRange { .. }
        | jai_codetree::CodeTreeError::InvalidProviderDeclarationAnchor { .. }
        | jai_codetree::CodeTreeError::InvalidNamedNode(_)
        | jai_codetree::CodeTreeError::SourceUnitMismatch { .. }
        | jai_codetree::CodeTreeError::MissingExtractIndex(_)
        | jai_codetree::CodeTreeError::MissingOperatorType(_)
        | jai_codetree::CodeTreeError::OperatorTypeOnNonOperator(_)
        | jai_codetree::CodeTreeError::InvalidRunModifiers(_)
        | jai_codetree::CodeTreeError::InvalidQueryKind(_)
        | jai_codetree::CodeTreeError::InvalidTypeDirective(_)
        | jai_codetree::CodeTreeError::InvalidTypeConstraint(_)
        | jai_codetree::CodeTreeError::MissingOperatorToken(_)
        | jai_codetree::CodeTreeError::Cycle(_)
        | jai_codetree::CodeTreeError::UnreachableNode(_)
        | jai_codetree::CodeTreeError::DuplicateVersion(_)
        | jai_codetree::CodeTreeError::ReservationCountMismatch { .. }
        | jai_codetree::CodeTreeError::ReservationVersionMismatch { .. }
        | jai_codetree::CodeTreeError::ReservationAllocatorMismatch { .. }
        | jai_codetree::CodeTreeError::VersionSpaceExhausted
        | jai_codetree::CodeTreeError::SchemaMismatch { .. }
        | jai_codetree::CodeTreeError::IncompleteMacroIdentifierRoles { .. }
        | jai_codetree::CodeTreeError::MacroIdentifierTextMismatch { .. }
        | jai_codetree::CodeTreeError::InvalidMacroBinders { .. }
        | jai_codetree::CodeTreeError::InvalidMacroBinderReference { .. } => {
            CodeTreeRuntimeError::InvalidValue
        },
    }
}
