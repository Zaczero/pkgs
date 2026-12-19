//! Lexical provenance for inserted and expanded syntax. The checker uses it
//! to perform lookup; this table does not create scopes or resolve names.

use jai_core::{ChunkedOnceTable, define_index};
use jai_intern::SyntaxContextId;

use crate::{LocalDeclId, NodeRef};

// A scope's authority belongs to the checker, but a provenance record must
// carry its identity without depending on the checker.
define_index!(pub struct ScopeId, unordered);

pub const ROOT_SYNTAX_CONTEXT: SyntaxContextId = SyntaxContextId::from_u32(0);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum InsertDestination {
    Insertion,
    /// Prefer the capture; fall through to the insertion on genuine absence.
    Anchored(LookupSite),
    /// Rebind free names to this Code scope only.
    Target(LookupSite),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct LookupSite {
    pub scope: ScopeId,
    pub syntax: SyntaxContextId,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct InsertHook {
    pub body: NodeRef,
    pub scope: ScopeId,
    pub context: SyntaxContextId,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct InsertHooks {
    pub on_break: Option<InsertHook>,
    pub on_continue: Option<InsertHook>,
    pub on_remove: Option<InsertHook>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SyntaxContextKind {
    Root,
    Expand {
        caller_ctx: SyntaxContextId,
        caller_scope: ScopeId,
        /// The lexical scope chain alone cannot cross a Code insertion.
        def_ctx: SyntaxContextId,
        def_scope: ScopeId,
        expand_local_scope: ScopeId,
        call_site: NodeRef,
    },
    Insert {
        insertion_ctx: SyntaxContextId,
        insertion_scope: ScopeId,
        fragment_local_scope: ScopeId,
        /// True for a string operand, not for Code rendered to fresh source.
        text_splice: bool,
        destination: InsertDestination,
        hooks: Option<InsertHooks>,
    },
}

pub struct SyntaxContextTable {
    entries: ChunkedOnceTable<Box<SyntaxContextKind>, 8>,
    next: u32,
}

impl SyntaxContextTable {
    pub const fn new() -> Self {
        Self {
            entries: ChunkedOnceTable::new(),
            next: 1,
        }
    }

    pub fn get(&self, id: SyntaxContextId) -> Option<&SyntaxContextKind> {
        if id == ROOT_SYNTAX_CONTEXT {
            Some(&SyntaxContextKind::Root)
        } else {
            self.entries.get(id.to_u32() - 1).map(Box::as_ref)
        }
    }

    /// Publish a fresh context. As with fragment IDs, the coordinator decides
    /// issuance order. All referenced scopes and contexts must already exist.
    pub fn append(&mut self, kind: SyntaxContextKind) -> SyntaxContextId {
        assert!(
            !matches!(kind, SyntaxContextKind::Root),
            "root context is unique"
        );
        let id = SyntaxContextId::from_u32(self.next);
        assert!(self.entries.insert(self.next - 1, Box::new(kind)).is_ok());
        self.next += 1;
        id
    }
}

impl Default for SyntaxContextTable {
    fn default() -> Self {
        Self::new()
    }
}

// Separate numeric domains can reuse indices in the same fragment.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LocalNode {
    Statement(crate::LocalStmtId),
    Expression(crate::LocalExprId),
    Type(crate::LocalTypeId),
    Declaration(LocalDeclId),
}

impl LocalNode {
    fn key(self) -> (u8, u32) {
        match self {
            Self::Statement(id) => (0, id.to_u32()),
            Self::Expression(id) => (1, id.to_u32()),
            Self::Type(id) => (2, id.to_u32()),
            Self::Declaration(id) => (3, id.to_u32()),
        }
    }
}

/// Sparse, immutable exceptions to a fragment's default context, used when a
/// rewrite splices nodes with distinct origins. Canonicalized at construction.
#[derive(Default)]
pub struct NodeCtxOverrides(Box<[(LocalNode, SyntaxContextId)]>);

impl NodeCtxOverrides {
    /// Returns `None` when a node was assigned more than one context.
    pub fn new(mut entries: Vec<(LocalNode, SyntaxContextId)>) -> Option<Self> {
        entries.sort_unstable_by_key(|(node, _)| node.key());
        if entries
            .array_windows()
            .any(|[first, second]| first.0 == second.0)
        {
            return None;
        }
        Some(Self(entries.into_boxed_slice()))
    }

    /// Only explicit overrides, in canonical node order (including a reset to root).
    pub fn iter(&self) -> impl Iterator<Item = (LocalNode, SyntaxContextId)> + '_ {
        self.0.iter().copied()
    }

    pub fn get(&self, node: LocalNode) -> Option<SyntaxContextId> {
        let index = self
            .0
            .binary_search_by_key(&node.key(), |(node, _)| node.key())
            .ok()?;
        Some(self.0[index].1)
    }
}
