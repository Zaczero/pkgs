//! Logical type nesting depth and the limit it is checked against.

use crate::{FileId, TextRange};

/// Maximum admitted logical type depth, with the root at depth zero.
///
/// The same cap applies to syntax, semantic types, and downstream consumers.
/// The deepest recursive path (Type_Info generation in debug builds) must
/// fit within half of the compiler stack budget, leaving room for its callers.
pub const MAX_TYPE_NESTING: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TypeNestingProvenance {
    Syntax,
    Source(FileId),
    Imported(FileId),
    Remapped(FileId),
}

impl TypeNestingProvenance {
    pub const fn file(self) -> Option<FileId> {
        match self {
            Self::Syntax => None,
            Self::Source(file) | Self::Imported(file) | Self::Remapped(file) => Some(file),
        }
    }
}

/// Logical nesting metadata carried beside a type tree. This metadata must
/// not become part of a canonical semantic `TypeId`: alias expansion and
/// imported copies need to carry their active source context separately.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TypeNesting {
    pub root_range: TextRange,
    pub depth: usize,
    pub exceeding_span: Option<TextRange>,
    pub provenance: TypeNestingProvenance,
}

impl Default for TypeNesting {
    fn default() -> Self {
        Self::root(TextRange::new(0, 0))
    }
}

impl TypeNesting {
    pub const fn root(root_range: TextRange) -> Self {
        Self {
            root_range,
            depth: 0,
            exceeding_span: None,
            provenance: TypeNestingProvenance::Syntax,
        }
    }

    pub const fn child(self, span: TextRange) -> Self {
        let depth = self.depth.saturating_add(1);
        Self {
            root_range: self.root_range,
            depth,
            exceeding_span: match self.exceeding_span {
                Some(existing) => Some(existing),
                None if depth > MAX_TYPE_NESTING => Some(span),
                None => None,
            },
            provenance: self.provenance,
        }
    }

    pub const fn rebase(self, relative: Self, span: TextRange) -> Self {
        let depth = self.depth.saturating_add(relative.depth);
        let exceeding_span = match self.exceeding_span {
            Some(existing) => Some(existing),
            None => match relative.exceeding_span {
                Some(existing) => Some(existing),
                None if depth > MAX_TYPE_NESTING => Some(span),
                None => None,
            },
        };
        let provenance = match relative.provenance {
            TypeNestingProvenance::Syntax => self.provenance,
            provenance => provenance,
        };
        Self {
            root_range: self.root_range,
            depth,
            exceeding_span,
            provenance,
        }
    }

    pub const fn with_provenance(self, provenance: TypeNestingProvenance) -> Self {
        Self { provenance, ..self }
    }

    pub const fn with_exceeding_span(self, span: Option<TextRange>) -> Self {
        let exceeding_span = match self.exceeding_span {
            Some(existing) => Some(existing),
            None => span,
        };
        Self {
            exceeding_span,
            ..self
        }
    }

    pub const fn is_exceeded(self) -> bool {
        self.exceeding_span.is_some()
    }
}
